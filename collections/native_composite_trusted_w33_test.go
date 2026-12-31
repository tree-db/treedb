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
	// StageWaveRebasedIntent on the serial flat-combiner leader. Retry bounded
	// waves so single-wave scheduling jitter on busy CI runners cannot flake
	// coalescing detection.
	const maxWaves = 5
	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

	addDelta := rebaseAddDelta(delta, 0, errors.New("unexpected underflow"))
	applyFn := func(_ int, doc []byte) ([]byte, bool, error) {
		return addDelta(doc)
	}
	wantTransfers := make(map[string]int64, workers+1)
	wantTransfers["tx-mixed"] = 25
	var (
		totalCommits   int64
		groupsDelta    uint64
		coalescedDelta uint64
	)
	for wave := 0; wave < maxWaves; wave++ {
		txns := make([]*Transaction, workers)
		for i := 0; i < workers; i++ {
			tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if bErr != nil {
				t.Fatalf("wave %d begin rebase tx %d: %v", wave, i, bErr)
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
				t.Fatalf("wave %d stage accounts rebase tx %d: %v", wave, i, sErr)
			}
			txID := fmt.Sprintf("tx-w%d-%d", wave, i)
			txDoc := fmt.Sprintf(`{"balance":%d,"seq":%d,"wave":%d,"memo":"%s"}`, delta, i, wave, bigMemo)
			if _, iErr := tx.Insert("transfers", []byte(txID), []byte(txDoc)); iErr != nil {
				_ = tx.Abort()
				t.Fatalf("wave %d insert transfer tx %d: %v", wave, i, iErr)
			}
			wantTransfers[txID] = delta
			txns[i] = tx
		}

		start := make(chan struct{})
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				<-start
				errs[idx] = txns[idx].Commit(ctx)
			}(i)
		}
		close(start)
		wg.Wait()
		for i, cErr := range errs {
			if cErr != nil {
				t.Fatalf("wave %d rebase tx %d commit failed: %v", wave, i, cErr)
			}
		}
		totalCommits += workers

		after := pubDB.Stats()
		groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
		coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
		if groupsDelta > 0 && coalescedDelta > 0 {
			break
		}
	}
	t.Logf("W33 trusted composite rebase stats: groups=%d coalesced=%d", groupsDelta, coalescedDelta)
	if groupsDelta == 0 || coalescedDelta == 0 {
		t.Fatalf("expected same-key rebase coalescing, got groups=%d coalesced=%d", groupsDelta, coalescedDelta)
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
