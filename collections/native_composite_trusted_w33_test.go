package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
)

func TestNativeCompositeTrustedRebaseAndReopenW33(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, mgr, accountsCol := openTxnELRTestDBAt(t, dir, "accounts", true)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
		t.Fatalf("create transfers: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "audit"}); err != nil {
		t.Fatalf("create audit: %v", err)
	}
	transfersCol, err := mgr.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("open transfers: %v", err)
	}
	auditCol, err := mgr.OpenCollection("audit")
	if err != nil {
		t.Fatalf("open audit: %v", err)
	}

	const (
		initialBal = int64(1000)
		workers    = 16
		delta      = int64(5)
	)
	elrMustSeedBalance(t, mgr, "accounts", "acct-1", initialBal)
	elrMustSeedBalance(t, mgr, "accounts", "acct-2", initialBal)
	staleDoc := []byte(`{"balance":1,"note":"` + strings.Repeat("stale-audit-entry-", 64) + `"}`)
	if _, err := auditCol.Insert([]byte("stale-1"), staleDoc); err != nil {
		t.Fatalf("seed audit stale-1: %v", err)
	}
	if _, err := auditCol.Insert([]byte("stale-2"), staleDoc); err != nil {
		t.Fatalf("seed audit stale-2: %v", err)
	}

	// 1. Mixed UpdateBatch + InsertBatch + DeleteBatch with compressible docs,
	// exercising commitNativePlanWithJournalLocked trusted composite framing.
	bigMemo := strings.Repeat("standard-settlement-memo-", 128)
	mixedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin mixed tx: %v", err)
	}
	acct2Updated := []byte(fmt.Sprintf(`{"balance":%d,"memo":"%s"}`, initialBal+25, bigMemo))
	if found, changed, err := mixedTx.Update("accounts", []byte("acct-2"), func(_ []byte) ([]byte, bool, error) {
		return acct2Updated, true, nil
	}); err != nil || !found || !changed {
		_ = mixedTx.Abort()
		t.Fatalf("mixed update accounts/acct-2: found=%v changed=%v err=%v", found, changed, err)
	}
	wantMixedTransfer := []byte(fmt.Sprintf(`{"balance":25,"memo":"%s"}`, bigMemo))
	if _, err := mixedTx.Insert("transfers", []byte("tx-mixed"), wantMixedTransfer); err != nil {
		_ = mixedTx.Abort()
		t.Fatalf("mixed insert transfers/tx-mixed: %v", err)
	}
	if _, err := mixedTx.Delete("audit", []byte("stale-1")); err != nil {
		_ = mixedTx.Abort()
		t.Fatalf("mixed delete audit/stale-1: %v", err)
	}
	if err := mixedTx.Commit(ctx); err != nil {
		t.Fatalf("commit mixed tx: %v", err)
	}

	// 2. Concurrent same-key wave rebase across accounts + transfers exercising
	// StageWaveRebasedIntent on the serial flat-combiner leader. Pre-stage
	// multiple commits per worker behind a ready barrier so all goroutines are
	// scheduled before release and spend their active window overlapping inside
	// Commit(ctx) even on fast-fsync 2-4 core CI runners. Retry bounded waves
	// as an additional guard against scheduling jitter.
	const (
		commitsPerWorker = 4
		maxWaves         = 20
	)
	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")
	beforeFallbacks := w28StatU64(before, "treedb.cache.cow.native_combiner_fallbacks")

	addDelta := rebaseAddDelta(delta, 0, errors.New("unexpected underflow"))
	applyFn := func(_ int, doc []byte) ([]byte, bool, error) {
		return addDelta(doc)
	}
	wantTransfers := make(map[string]int64, workers*commitsPerWorker+1)
	wantTransfers["tx-mixed"] = 25
	var (
		totalCommits   int64
		groupsDelta    uint64
		coalescedDelta uint64
		fallbacksDelta uint64
	)
	for wave := 0; wave < maxWaves; wave++ {
		txns := make([][]*Transaction, workers)
		abortStaged := func() {
			for _, workerTxns := range txns {
				for _, tx := range workerTxns {
					if tx != nil {
						_ = tx.Abort()
					}
				}
			}
		}
		for i := 0; i < workers; i++ {
			txns[i] = make([]*Transaction, commitsPerWorker)
			for j := 0; j < commitsPerWorker; j++ {
				tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if bErr != nil {
					abortStaged()
					t.Fatalf("wave %d begin rebase tx %d/%d: %v", wave, i, j, bErr)
				}
				if _, sErr := tx.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
					"accounts",
					[][]byte{[]byte("acct-1")},
					applyFn,
					applyFn,
					nil,
					nil,
				); sErr != nil {
					_ = tx.Abort()
					abortStaged()
					t.Fatalf("wave %d stage accounts rebase tx %d/%d: %v", wave, i, j, sErr)
				}
				txID := fmt.Sprintf("tx-w%d-%d-%d", wave, i, j)
				txDoc := fmt.Sprintf(`{"balance":%d,"seq":%d,"iter":%d,"wave":%d,"memo":"%s"}`, delta, i, j, wave, bigMemo)
				if _, iErr := tx.Insert("transfers", []byte(txID), []byte(txDoc)); iErr != nil {
					_ = tx.Abort()
					abortStaged()
					t.Fatalf("wave %d insert transfer tx %d/%d: %v", wave, i, j, iErr)
				}
				wantTransfers[txID] = delta
				txns[i][j] = tx
			}
		}

		start := make(chan struct{})
		errs := make([]error, workers)
		var (
			ready sync.WaitGroup
			wg    sync.WaitGroup
		)
		ready.Add(workers)
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				ready.Done()
				<-start
				for j, tx := range txns[idx] {
					if cErr := tx.Commit(ctx); cErr != nil {
						errs[idx] = fmt.Errorf("tx %d: %w", j, cErr)
						for _, rem := range txns[idx][j+1:] {
							_ = rem.Abort()
						}
						return
					}
				}
			}(i)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		for i, cErr := range errs {
			if cErr != nil {
				t.Fatalf("wave %d rebase worker %d commit failed: %v", wave, i, cErr)
			}
		}
		totalCommits += workers * commitsPerWorker

		after := pubDB.Stats()
		groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
		coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
		fallbacksDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_fallbacks") - beforeFallbacks
		if groupsDelta > 0 && coalescedDelta > 0 {
			break
		}
	}
	t.Logf("W33 trusted composite rebase stats: groups=%d coalesced=%d fallbacks=%d commits=%d",
		groupsDelta, coalescedDelta, fallbacksDelta, totalCommits)
	if groupsDelta == 0 || coalescedDelta == 0 {
		t.Fatalf("expected same-key rebase coalescing, got groups=%d coalesced=%d fallbacks=%d commits=%d",
			groupsDelta, coalescedDelta, fallbacksDelta, totalCommits)
	}

	wantAcct1 := initialBal + totalCommits*delta
	wantAcct2 := initialBal + 25

	checkLive := func(t *testing.T, a, tr, au *Collection) {
		t.Helper()
		if got := mustGetRebaseBalance(t, a, "acct-1"); got != wantAcct1 {
			t.Fatalf("accounts/acct-1=%d want %d", got, wantAcct1)
		}
		if got := mustGetRebaseBalance(t, a, "acct-2"); got != wantAcct2 {
			t.Fatalf("accounts/acct-2=%d want %d", got, wantAcct2)
		}
		for id, want := range wantTransfers {
			if got := mustGetRebaseBalance(t, tr, id); got != want {
				t.Fatalf("transfers/%s=%d want %d", id, got, want)
			}
		}
		gotMixed, err := tr.Get([]byte("tx-mixed"))
		if err != nil || gotMixed == nil || !bytes.Equal(gotMixed, wantMixedTransfer) {
			t.Fatalf("transfers/tx-mixed err=%v len=%d want=%d", err, len(gotMixed), len(wantMixedTransfer))
		}
		if got, err := au.Get([]byte("stale-1")); err != nil || got != nil {
			t.Fatalf("audit/stale-1 should be deleted: got=%d err=%v", len(got), err)
		}
		gotStale2, err := au.Get([]byte("stale-2"))
		if err != nil || gotStale2 == nil || !bytes.Equal(gotStale2, staleDoc) {
			t.Fatalf("audit/stale-2 err=%v len=%d want=%d mismatch", err, len(gotStale2), len(staleDoc))
		}
	}
	checkLive(t, accountsCol, transfersCol, auditCol)

	// Crash-style copy before Close to force CommandWAL replay on reopen.
	crashDir := t.TempDir()
	w28CopyDirSkipLock(t, dir, crashDir)

	if err := mgr.Close(); err != nil {
		t.Fatalf("close mgr: %v", err)
	}
	if err := pubDB.Close(); err != nil {
		t.Fatalf("close pubDB: %v", err)
	}

	reopenCheck := func(label, path string) {
		t.Helper()
		rdb, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, path))
		if err != nil {
			t.Fatalf("%s reopen db: %v", label, err)
		}
		defer func() {
			if cErr := rdb.Close(); cErr != nil {
				t.Errorf("%s close db: %v", label, cErr)
			}
		}()
		backend, err := rdb.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("%s backend: %v", label, err)
		}
		rmgr := NewCollectionManager(backend)
		defer func() {
			if cErr := rmgr.Close(); cErr != nil {
				t.Errorf("%s close mgr: %v", label, cErr)
			}
		}()
		ra, err := rmgr.OpenCollection("accounts")
		if err != nil {
			t.Fatalf("%s open accounts: %v", label, err)
		}
		rt, err := rmgr.OpenCollection("transfers")
		if err != nil {
			t.Fatalf("%s open transfers: %v", label, err)
		}
		rau, err := rmgr.OpenCollection("audit")
		if err != nil {
			t.Fatalf("%s open audit: %v", label, err)
		}
		checkLive(t, ra, rt, rau)
	}

	reopenCheck("crash_replay", crashDir)
	reopenCheck("clean_reopen", dir)
}
