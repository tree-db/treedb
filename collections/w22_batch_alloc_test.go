package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func w22_3_openNativeManager(t testing.TB, colName string) (*CollectionManager, *Collection) {
	t.Helper()
	dir := t.TempDir()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileFast, dir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	t.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: colName}); err != nil {
		t.Fatalf("CreateCollection(%q): %v", colName, err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", colName, err)
	}
	return mgr, col
}

func w22_3_makeSortedIDs(prefix string, n int) [][]byte {
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%s-%06d", prefix, i))
	}
	return ids
}

func w22_3_makeDocs(ids [][]byte, v int) [][]byte {
	docs := make([][]byte, len(ids))
	for i, id := range ids {
		docs[i] = []byte(fmt.Sprintf(`{"_id":%q,"v":%d,"pad":"w22-3-payload-%04d"}`, string(id), v, i))
	}
	return docs
}

func TestW22_3_TransactionSizeGuard(t *testing.T) {
	size := unsafe.Sizeof(Transaction{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", size)
	if size > 296 {
		t.Fatalf("Transaction struct grew past cap: got %d bytes, want <= 296", size)
	}
}

func TestW22_3_InsertBatch_SortedAndUnsortedDuplicates(t *testing.T) {
	ctx := context.Background()
	mgr, col := w22_3_openNativeManager(t, "items")

	// 1. Sorted unique fast path (N=64) succeeds.
	sortedIDs := w22_3_makeSortedIDs("s", 64)
	sortedDocs := w22_3_makeDocs(sortedIDs, 1)
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.InsertBatch("items", sortedIDs, sortedDocs); err != nil {
		_ = tx.Abort()
		t.Fatalf("sorted InsertBatch: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit sorted InsertBatch: %v", err)
	}
	for i, id := range sortedIDs {
		got, err := col.Get(id)
		if err != nil {
			t.Fatalf("col.Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, sortedDocs[i]) {
			t.Fatalf("col.Get(%q) = %s, want %s", id, got, sortedDocs[i])
		}
	}

	// 2. Sorted adjacent duplicate returns ErrDocumentExists with zero partial writes.
	adjIDs := [][]byte{[]byte("a-0001"), []byte("a-0002"), []byte("a-0002"), []byte("a-0003")}
	adjDocs := w22_3_makeDocs(adjIDs, 2)
	tx, err = mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.InsertBatch("items", adjIDs, adjDocs); !errors.Is(err, ErrDocumentExists) {
		_ = tx.Abort()
		t.Fatalf("sorted adjacent dup err = %v, want ErrDocumentExists", err)
	}
	if doc, err := tx.Get("items", []byte("a-0001")); err != nil || doc != nil {
		_ = tx.Abort()
		t.Fatalf("expected zero partial writes on adjacent duplicate, got doc=%q err=%v", doc, err)
	}
	_ = tx.Abort()

	// 3. Unsorted small batch (len <= 4) duplicate detection.
	smallDupIDs := [][]byte{[]byte("u-0003"), []byte("u-0001"), []byte("u-0003")}
	smallDupDocs := w22_3_makeDocs(smallDupIDs, 3)
	tx, err = mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.InsertBatch("items", smallDupIDs, smallDupDocs); !errors.Is(err, ErrDocumentExists) {
		_ = tx.Abort()
		t.Fatalf("small unsorted dup err = %v, want ErrDocumentExists", err)
	}
	_ = tx.Abort()

	// 4. Unsorted larger batch (len == 32 > 4, pooled seen map) duplicate detection
	// followed by unique unsorted insert verifying clear(seen) left no stale keys.
	unsortedBase := w22_3_makeSortedIDs("u", 32)
	// Reverse to guarantee !sortedUnique.
	unsortedIDs := make([][]byte, len(unsortedBase))
	for i := range unsortedBase {
		unsortedIDs[i] = unsortedBase[len(unsortedBase)-1-i]
	}
	unsortedDupIDs := append([][]byte(nil), unsortedIDs...)
	unsortedDupIDs[25] = unsortedDupIDs[3]
	unsortedDupDocs := w22_3_makeDocs(unsortedDupIDs, 4)

	tx, err = mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.InsertBatch("items", unsortedDupIDs, unsortedDupDocs); !errors.Is(err, ErrDocumentExists) {
		_ = tx.Abort()
		t.Fatalf("unsorted dup err = %v, want ErrDocumentExists", err)
	}
	if doc, err := tx.Get("items", unsortedDupIDs[0]); err != nil || doc != nil {
		_ = tx.Abort()
		t.Fatalf("expected zero partial writes on unsorted duplicate, got doc=%q err=%v", doc, err)
	}
	// Now insert the unique unsorted batch (reusing pooled seen map).
	unsortedDocs := w22_3_makeDocs(unsortedIDs, 5)
	if err := tx.InsertBatch("items", unsortedIDs, unsortedDocs); err != nil {
		_ = tx.Abort()
		t.Fatalf("unique unsorted InsertBatch: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit unique unsorted InsertBatch: %v", err)
	}
	for i, id := range unsortedIDs {
		got, err := col.Get(id)
		if err != nil {
			t.Fatalf("col.Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, unsortedDocs[i]) {
			t.Fatalf("col.Get(%q) = %s, want %s", id, got, unsortedDocs[i])
		}
	}

	// 5. Concurrent sorted & unsorted InsertBatch under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 4; round++ {
				ids := w22_3_makeSortedIDs(fmt.Sprintf("c%d-r%d", g, round), 24)
				if (g+round)%2 == 1 {
					for l, r := 0, len(ids)-1; l < r; l, r = l+1, r-1 {
						ids[l], ids[r] = ids[r], ids[l]
					}
				}
				docs := w22_3_makeDocs(ids, g*100+round)
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				if err := tx.InsertBatch("items", ids, docs); err != nil {
					_ = tx.Abort()
					errCh <- err
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent InsertBatch: %v", err)
	}
}

func TestW22_3_ReplaceBatch_SortedAndUnsortedSupersede(t *testing.T) {
	ctx := context.Background()
	mgr, col := w22_3_openNativeManager(t, "items")

	seedIDs := w22_3_makeSortedIDs("r", 64)
	seedDocs := w22_3_makeDocs(seedIDs, 1)
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.InsertBatch("items", seedIDs, seedDocs); err != nil {
		_ = tx.Abort()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	// 1. Sorted unique ReplaceBatch (N=64 > 16 -> exercises pooled plan slice).
	v2Docs := w22_3_makeDocs(seedIDs, 2)
	tx, err = mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	replaced, err := tx.ReplaceBatch("items", seedIDs, v2Docs)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("sorted ReplaceBatch: %v", err)
	}
	if replaced != len(seedIDs) {
		_ = tx.Abort()
		t.Fatalf("sorted ReplaceBatch count = %d, want %d", replaced, len(seedIDs))
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit sorted ReplaceBatch: %v", err)
	}
	for i, id := range seedIDs {
		got, err := col.Get(id)
		if err != nil {
			t.Fatalf("col.Get(%q): %v", id, err)
		}
		if !bytes.Equal(got, v2Docs[i]) {
			t.Fatalf("col.Get(%q) = %s, want %s", id, got, v2Docs[i])
		}
	}

	// 2. Unsorted ReplaceBatch with duplicate IDs (last-write-wins supersede)
	// and missing IDs (skipped), exercising both pooled plan and pooled seenIdx.
	var batchIDs [][]byte
	var batchDocs [][]byte
	// Add 24 existing rows in reverse order with v=3, plus 4 missing rows,
	// plus 8 duplicate overrides with v=99.
	for i := 23; i >= 0; i-- {
		batchIDs = append(batchIDs, seedIDs[i])
		batchDocs = append(batchDocs, []byte(fmt.Sprintf(`{"_id":%q,"v":3}`, string(seedIDs[i]))))
	}
	for i := 0; i < 4; i++ {
		mid := []byte(fmt.Sprintf("missing-%04d", i))
		batchIDs = append(batchIDs, mid)
		batchDocs = append(batchDocs, []byte(fmt.Sprintf(`{"_id":%q,"v":999}`, string(mid))))
	}
	for i := 0; i < 8; i++ {
		batchIDs = append(batchIDs, seedIDs[i])
		batchDocs = append(batchDocs, []byte(fmt.Sprintf(`{"_id":%q,"v":99}`, string(seedIDs[i]))))
	}

	tx, err = mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	replaced, err = tx.ReplaceBatch("items", batchIDs, batchDocs)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("unsorted ReplaceBatch: %v", err)
	}
	if replaced != 32 {
		_ = tx.Abort()
		t.Fatalf("unsorted ReplaceBatch count = %d, want 32", replaced)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit unsorted ReplaceBatch: %v", err)
	}
	for i := 0; i < 8; i++ {
		got, err := col.Get(seedIDs[i])
		if err != nil {
			t.Fatalf("col.Get(%q): %v", seedIDs[i], err)
		}
		want := []byte(fmt.Sprintf(`{"_id":%q,"v":99}`, string(seedIDs[i])))
		if !bytes.Equal(got, want) {
			t.Fatalf("superseded row %q = %s, want %s", seedIDs[i], got, want)
		}
	}
	for i := 8; i < 24; i++ {
		got, err := col.Get(seedIDs[i])
		if err != nil {
			t.Fatalf("col.Get(%q): %v", seedIDs[i], err)
		}
		want := []byte(fmt.Sprintf(`{"_id":%q,"v":3}`, string(seedIDs[i])))
		if !bytes.Equal(got, want) {
			t.Fatalf("row %q = %s, want %s", seedIDs[i], got, want)
		}
	}

	// 3. Concurrent sorted & unsorted ReplaceBatch on disjoint partitions under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			partIDs := append([][]byte(nil), seedIDs[g*16:(g+1)*16]...)
			// Pad to 20 entries so len > 16 (uses pool).
			if g%2 == 1 {
				for l, r := 0, len(partIDs)-1; l < r; l, r = l+1, r-1 {
					partIDs[l], partIDs[r] = partIDs[r], partIDs[l]
				}
				partIDs = append(partIDs, partIDs[:4]...)
			} else {
				for k := 0; k < 4; k++ {
					partIDs = append(partIDs, []byte(fmt.Sprintf("z-missing-%d-%d", g, k)))
				}
			}
			wantCount := 16
			if g%2 == 1 {
				wantCount = 20
			}
			for round := 0; round < 6; round++ {
				docs := w22_3_makeDocs(partIDs, 100+round)
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				cnt, err := tx.ReplaceBatch("items", partIDs, docs)
				if err != nil {
					_ = tx.Abort()
					errCh <- err
					return
				}
				if cnt != wantCount {
					_ = tx.Abort()
					errCh <- fmt.Errorf("goroutine %d round %d: replaced=%d, want %d", g, round, cnt, wantCount)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent ReplaceBatch: %v", err)
	}
}

func TestW22_3_LockKeysForReadCommittedRefreshBatch_ConcurrentRefreshAndRowLockRetention(t *testing.T) {
	ctx := context.Background()
	mgr, _ := w22_3_openNativeManager(t, "accounts")

	ids := w22_3_makeSortedIDs("acc", 32)
	docs := w22_3_makeDocs(ids, 1)
	txSeed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction seed: %v", err)
	}
	if err := txSeed.InsertBatch("accounts", ids, docs); err != nil {
		_ = txSeed.Abort()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := txSeed.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	var refreshedCount atomic.Int64
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	// 4 workers concurrently acquire row locks on the same sorted batch,
	// forcing FIFO waits (rowLockKeyRetained == true), RC snapshot refreshes,
	// baseline doc clones via allocBatchDocBytesLocked, and ReplaceBatch + Commit.
	for g := 0; g < 4; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			var entries []RowLockBatchEntry
			for round := 0; round < 10; round++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				var anyRefreshed bool
				entries, anyRefreshed, err = tx.LockKeysForReadCommittedRefreshBatch(
					ctx, "accounts", ids, RowLockModeUpdate, false, false, entries[:0],
				)
				if err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d lock: %w", g, round, err)
					return
				}
				if anyRefreshed {
					refreshedCount.Add(1)
				}
				if len(entries) != len(ids) {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d: entries=%d, want %d", g, round, len(entries), len(ids))
					return
				}
				if round%3 == 0 {
					// Exercise Abort path while holding locks + batchDocChunks.
					if err := tx.Abort(); err != nil {
						errCh <- err
						return
					}
					continue
				}
				newDocs := w22_3_makeDocs(ids, g*100+round+2)
				cnt, err := tx.ReplaceBatch("accounts", ids, newDocs)
				if err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d replace: %w", g, round, err)
					return
				}
				if cnt != len(ids) {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d: replaced=%d, want %d", g, round, cnt, len(ids))
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- fmt.Errorf("worker %d round %d commit: %w", g, round, err)
					return
				}
			}
		}()
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent RC refresh batch: %v", err)
	}
	if refreshedCount.Load() == 0 {
		t.Logf("note: 0 RC refreshes observed in concurrent run; running deterministic refresh check")
	}

	// Deterministic RC refresh + row-lock retention check:
	// txHolder locks ids[0..15], updates and commits while txWaiter blocks on ids[0..15].
	txHolder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction holder: %v", err)
	}
	if _, _, err := txHolder.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", ids[:16], RowLockModeUpdate, false, false, nil); err != nil {
		_ = txHolder.Abort()
		t.Fatalf("holder lock: %v", err)
	}
	txWaiter, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = txHolder.Abort()
		t.Fatalf("BeginTransaction waiter: %v", err)
	}
	waitDone := make(chan error, 1)
	var waiterRefreshed bool
	go func() {
		_, ref, lErr := txWaiter.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", ids[:16], RowLockModeUpdate, false, false, nil)
		waiterRefreshed = ref
		waitDone <- lErr
	}()

	holderDocs := w22_3_makeDocs(ids[:16], 777)
	if _, err := txHolder.ReplaceBatch("accounts", ids[:16], holderDocs); err != nil {
		_ = txHolder.Abort()
		t.Fatalf("holder ReplaceBatch: %v", err)
	}
	if err := txHolder.Commit(ctx); err != nil {
		t.Fatalf("holder Commit: %v", err)
	}
	if err := <-waitDone; err != nil {
		_ = txWaiter.Abort()
		t.Fatalf("waiter LockKeysForReadCommittedRefreshBatch: %v", err)
	}
	if !waiterRefreshed {
		_ = txWaiter.Abort()
		t.Fatalf("expected waiter to observe RC snapshot refresh")
	}
	gotDoc, err := txWaiter.Get("accounts", ids[0])
	if err != nil {
		_ = txWaiter.Abort()
		t.Fatalf("waiter Get: %v", err)
	}
	if !bytes.Equal(gotDoc, holderDocs[0]) {
		_ = txWaiter.Abort()
		t.Fatalf("waiter saw %s, want %s", gotDoc, holderDocs[0])
	}
	if err := txWaiter.Commit(ctx); err != nil {
		t.Fatalf("waiter Commit: %v", err)
	}
}

func TestW22_3_StageReadCommittedRebaseBatchIndexed_ConflictRebaseCommitAndAbort(t *testing.T) {
	ctx := context.Background()
	mgr, col := w22_3_openNativeManager(t, "counters")

	ids := w22_3_makeSortedIDs("ctr", 32)
	initDocs := make([][]byte, len(ids))
	for i, id := range ids {
		initDocs[i] = []byte(fmt.Sprintf(`{"_id":%q,"v":1}`, string(id)))
	}
	txSeed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction seed: %v", err)
	}
	if err := txSeed.InsertBatch("counters", ids, initDocs); err != nil {
		_ = txSeed.Abort()
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := txSeed.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	incDoc := func(delta int) func(idx int, cur []byte) ([]byte, bool, error) {
		return func(_ int, cur []byte) ([]byte, bool, error) {
			var obj struct {
				ID string `json:"_id"`
				V  int    `json:"v"`
			}
			if err := json.Unmarshal(cur, &obj); err != nil {
				return nil, false, err
			}
			obj.V += delta
			out, err := json.Marshal(obj)
			if err != nil {
				return nil, false, err
			}
			return out, true, nil
		}
	}

	// Open tx1 and stage +10 across all 32 keys via StageReadCommittedRebaseBatchIndexed.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	var commitRebaseCalls atomic.Int64
	var cleanupCalls atomic.Int64
	apply10 := incDoc(10)
	commit10 := func(idx int, live []byte) ([]byte, bool, error) {
		commitRebaseCalls.Add(1)
		return apply10(idx, live)
	}
	matched, err := tx1.StageReadCommittedRebaseBatchIndexed(
		"counters", ids, apply10, commit10, func() { cleanupCalls.Add(1) },
	)
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 StageReadCommittedRebaseBatchIndexed: %v", err)
	}
	if matched != len(ids) {
		_ = tx1.Abort()
		t.Fatalf("tx1 matched = %d, want %d", matched, len(ids))
	}

	// Concurrent tx2 updates first 16 rows (+1) and commits before tx1 commits.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	matched2, err := tx2.StageReadCommittedRebaseBatchIndexed("counters", ids[:16], incDoc(1), incDoc(1), nil)
	if err != nil || matched2 != 16 {
		_ = tx2.Abort()
		_ = tx1.Abort()
		t.Fatalf("tx2 StageReadCommittedRebaseBatchIndexed: matched=%d err=%v", matched2, err)
	}
	if err := tx2.Commit(ctx); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx2 Commit: %v", err)
	}

	// Now commit tx1: conflicted rows [0..15] must rebase to 1+1+10=12,
	// unconflicted rows [16..31] must commit as 1+10=11.
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	if commitRebaseCalls.Load() < 16 {
		t.Fatalf("expected >= 16 commit rebase callbacks, got %d", commitRebaseCalls.Load())
	}
	if cleanupCalls.Load() == 0 {
		t.Fatalf("expected onCommitCleanup to be invoked on tx1 Commit")
	}

	for i, id := range ids {
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("col.Get(%q): %v", id, err)
		}
		var obj struct {
			V int `json:"v"`
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatalf("unmarshal %q: %v", id, err)
		}
		wantV := 11
		if i < 16 {
			wantV = 12
		}
		if obj.V != wantV {
			t.Fatalf("row %q v=%d, want %d", id, obj.V, wantV)
		}
	}

	// Verify Abort() path releases pooled batchDocChunks and runs onCommitCleanup
	// without mutating committed state.
	for round := 0; round < 8; round++ {
		txAbort, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("round %d BeginTransaction: %v", round, err)
		}
		var abortCleanups atomic.Int64
		m, err := txAbort.StageReadCommittedRebaseBatchIndexed(
			"counters", ids, incDoc(50), incDoc(50), func() { abortCleanups.Add(1) },
		)
		if err != nil || m != len(ids) {
			_ = txAbort.Abort()
			t.Fatalf("round %d stage: matched=%d err=%v", round, m, err)
		}
		if err := txAbort.Abort(); err != nil {
			t.Fatalf("round %d Abort: %v", round, err)
		}
		if abortCleanups.Load() != 1 {
			t.Fatalf("round %d abortCleanups = %d, want 1", round, abortCleanups.Load())
		}
	}
	raw, err := col.Get(ids[0])
	if err != nil {
		t.Fatalf("col.Get after aborts: %v", err)
	}
	var afterAbort struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal(raw, &afterAbort); err != nil {
		t.Fatalf("unmarshal after aborts: %v", err)
	}
	if afterAbort.V != 12 {
		t.Fatalf("row 0 after aborts v=%d, want 12", afterAbort.V)
	}
}

func BenchmarkW22_3_InsertBatch(b *testing.B) {
	for _, n := range []int{256, 1024} {
		for _, sorted := range []bool{true, false} {
			order := "Sorted"
			if !sorted {
				order = "Unsorted"
			}
			b.Run(fmt.Sprintf("%s_N%d", order, n), func(b *testing.B) {
				mgr, _ := w22_3_openNativeManager(b, "bench_ins")
				ids := w22_3_makeSortedIDs("k", n)
				if !sorted {
					for l, r := 0, len(ids)-1; l < r; l, r = l+1, r-1 {
						ids[l], ids[r] = ids[r], ids[l]
					}
				}
				docs := w22_3_makeDocs(ids, 1)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						b.Fatal(err)
					}
					if err := tx.InsertBatch("bench_ins", ids, docs); err != nil {
						_ = tx.Abort()
						b.Fatal(err)
					}
					if err := tx.Abort(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkW22_3_ReplaceBatch(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{256, 1024} {
		for _, sorted := range []bool{true, false} {
			order := "Sorted"
			if !sorted {
				order = "Unsorted"
			}
			b.Run(fmt.Sprintf("%s_N%d", order, n), func(b *testing.B) {
				mgr, _ := w22_3_openNativeManager(b, "bench_rep")
				ids := w22_3_makeSortedIDs("k", n)
				seedDocs := w22_3_makeDocs(ids, 1)
				txSeed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					b.Fatal(err)
				}
				if err := txSeed.InsertBatch("bench_rep", ids, seedDocs); err != nil {
					_ = txSeed.Abort()
					b.Fatal(err)
				}
				if err := txSeed.Commit(ctx); err != nil {
					b.Fatal(err)
				}
				if !sorted {
					for l, r := 0, len(ids)-1; l < r; l, r = l+1, r-1 {
						ids[l], ids[r] = ids[r], ids[l]
					}
				}
				repDocs := w22_3_makeDocs(ids, 2)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						b.Fatal(err)
					}
					if _, err := tx.ReplaceBatch("bench_rep", ids, repDocs); err != nil {
						_ = tx.Abort()
						b.Fatal(err)
					}
					if err := tx.Abort(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkW22_3_LockKeysForReadCommittedRefreshBatch(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("N%d", n), func(b *testing.B) {
			mgr, _ := w22_3_openNativeManager(b, "bench_lock")
			ids := w22_3_makeSortedIDs("k", n)
			seedDocs := w22_3_makeDocs(ids, 1)
			txSeed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatal(err)
			}
			if err := txSeed.InsertBatch("bench_lock", ids, seedDocs); err != nil {
				_ = txSeed.Abort()
				b.Fatal(err)
			}
			if err := txSeed.Commit(ctx); err != nil {
				b.Fatal(err)
			}
			entries := make([]RowLockBatchEntry, 0, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					b.Fatal(err)
				}
				entries, _, err = tx.LockKeysForReadCommittedRefreshBatch(ctx, "bench_lock", ids, RowLockModeUpdate, false, false, entries[:0])
				if err != nil {
					_ = tx.Abort()
					b.Fatal(err)
				}
				if err := tx.Abort(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
