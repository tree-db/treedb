package collections

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
)

func w28StatU64(stats map[string]string, key string) uint64 {
	if stats == nil {
		return 0
	}
	v, ok := stats[key]
	if !ok {
		return 0
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func w28CopyDirSkipLock(t testing.TB, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		base := filepath.Base(path)
		if base == "LOCK" || base == "lock" || filepath.Ext(base) == ".lock" {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			_ = out.Close()
			return err
		}
		return out.Close()
	})
	if err != nil {
		t.Fatalf("copy db dir %s -> %s: %v", src, dst, err)
	}
}

func w28ReopenAndCheckBalances(t testing.TB, dir, colName string, want map[string]int64) {
	t.Helper()
	reopenDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("reopen semantic db: %v", err)
	}
	defer func() {
		if closeErr := reopenDB.Close(); closeErr != nil {
			t.Errorf("close reopened db: %v", closeErr)
		}
	}()
	backend, err := reopenDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopened native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() {
		if closeErr := mgr.Close(); closeErr != nil {
			t.Errorf("close reopened manager: %v", closeErr)
		}
	}()
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("reopen collection %q: %v", colName, err)
	}
	for id, wantBal := range want {
		got := mustGetRebaseBalance(t, col, id)
		if got != wantBal {
			t.Fatalf("after WAL replay reopen %s: balance=%d, want %d", id, got, wantBal)
		}
	}
}

func TestConcurrentHotKeyRebase_CoalescesIntoSingleNativeWave(t *testing.T) {
	t.Run("coalesce_and_wal_replay", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		pubDB, mgr, col := openTxnELRTestDBAt(t, dir, "accounts", true)
		const (
			initialBal = int64(100)
			workers    = 16
		)
		elrMustSeedBalance(t, mgr, "accounts", "acct-1", initialBal)

		before := pubDB.Stats()
		beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
		beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

		// Pre-begin and stage all 16 transactions before releasing them together
		// at the commit barrier so they reliably enter the same flat-combiner wave.
		txns := make([]*Transaction, workers)
		incFn := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))
		for i := 0; i < workers; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("begin tx %d: %v", i, err)
			}
			if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("acct-1"), incFn); err != nil {
				_ = tx.Abort()
				t.Fatalf("stage rebase tx %d: %v", i, err)
			}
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

		for i, err := range errs {
			if err != nil {
				t.Fatalf("tx %d commit failed: %v", i, err)
			}
		}

		wantBal := initialBal + workers
		if got := mustGetRebaseBalance(t, col, "acct-1"); got != wantBal {
			t.Fatalf("acct-1 balance=%d, want %d", got, wantBal)
		}

		after := pubDB.Stats()
		groupsDelta := w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
		coalescedDelta := w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
		t.Logf("hot-key rebase wave stats: groups=%d coalesced=%d", groupsDelta, coalescedDelta)
		if groupsDelta == 0 || coalescedDelta == 0 {
			t.Fatalf("expected same-key rebase coalescing (groups=%d coalesced=%d), want both > 0", groupsDelta, coalescedDelta)
		}

		// Simulate unclean crash recovery by copying the live DB directory
		// BEFORE closing pubDB so reopen must replay Command WAL frames.
		crashDir := t.TempDir()
		w28CopyDirSkipLock(t, dir, crashDir)
		w28ReopenAndCheckBalances(t, crashDir, "accounts", map[string]int64{"acct-1": wantBal})
	})

	t.Run("row_lock_mutual_exclusion", func(t *testing.T) {
		var tbl txnRowLockTable
		key := txnKeyID{collection: "accounts", docID: "acct-1"}
		txA := &Transaction{}
		txB := &Transaction{}
		txC := &Transaction{}

		// RebaseCommit + RebaseCommit MUST be compatible.
		if got, _, _, _ := tbl.tryAcquireCore(key, txA, RowLockModeRebaseCommit, true); !got {
			t.Fatal("txA failed to acquire RowLockModeRebaseCommit")
		}
		if got, _, _, _ := tbl.tryAcquireCore(key, txB, RowLockModeRebaseCommit, true); !got {
			t.Fatal("txB should coexist with txA under RowLockModeRebaseCommit")
		}

		// Explicit FOR UPDATE, non-rebase Update, NoKeyUpdate, Share, KeyShare
		// MUST all be mutually exclusive with RowLockModeRebaseCommit.
		for _, mode := range []RowLockMode{
			RowLockModeUpdate,
			RowLockModeNoKeyUpdate,
			RowLockModeShare,
			RowLockModeKeyShare,
		} {
			if got, _, _, _ := tbl.tryAcquireCoreWithWait(key, txC, mode, false, false); got {
				t.Fatalf("mode %d unexpectedly acquired while RowLockModeRebaseCommit is held", mode)
			}
		}

		tbl.releaseOne(txA, key)
		tbl.releaseOne(txB, key)

		// Conversely, while Update or Share is held, RowLockModeRebaseCommit MUST wait.
		for _, held := range []RowLockMode{
			RowLockModeUpdate,
			RowLockModeNoKeyUpdate,
			RowLockModeShare,
			RowLockModeKeyShare,
		} {
			if got, _, _, _ := tbl.tryAcquireCore(key, txA, held, true); !got {
				t.Fatalf("txA failed to acquire mode %d", held)
			}
			if got, _, _, _ := tbl.tryAcquireCoreWithWait(key, txB, RowLockModeRebaseCommit, false, false); got {
				t.Fatalf("RowLockModeRebaseCommit unexpectedly acquired while mode %d is held", held)
			}
			tbl.releaseOne(txA, key)
		}

		// Confirm waiting RowLockModeRebaseCommit wakes and acquires when Update releases.
		if got, _, _, _ := tbl.tryAcquireCore(key, txA, RowLockModeUpdate, true); !got {
			t.Fatal("txA failed to acquire RowLockModeUpdate")
		}
		gotB, waitB, _, _ := tbl.tryAcquireCore(key, txB, RowLockModeRebaseCommit, true)
		if gotB || waitB == nil {
			t.Fatalf("txB should queue behind RowLockModeUpdate: got=%v wait=%v", gotB, waitB != nil)
		}
		gotC, waitC, _, _ := tbl.tryAcquireCore(key, txC, RowLockModeRebaseCommit, true)
		if gotC || waitC == nil {
			t.Fatalf("txC should queue behind txA: got=%v wait=%v", gotC, waitC != nil)
		}
		tbl.releaseOne(txA, key)
		select {
		case <-waitB:
		case <-time.After(2 * time.Second):
			t.Fatal("txB was not woken after txA released RowLockModeUpdate")
		}
		select {
		case <-waitC:
		case <-time.After(2 * time.Second):
			t.Fatal("txC was not woken alongside txB for RowLockModeRebaseCommit")
		}
		if got, _, _, _ := tbl.tryAcquireCore(key, txB, RowLockModeRebaseCommit, true); !got {
			t.Fatal("txB failed to acquire after wake")
		}
		if got, _, _, _ := tbl.tryAcquireCore(key, txC, RowLockModeRebaseCommit, true); !got {
			t.Fatal("txC failed to acquire alongside txB after wake")
		}
		tbl.releaseOne(txB, key)
		tbl.releaseOne(txC, key)
	})

	t.Run("change_stream_fails_closed", func(t *testing.T) {
		ctx := context.Background()
		pubDB, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "acct-1", 10)

		stream, err := mgr.Watch(ctx, WatchOptions{Collection: "accounts", BufferSize: 64})
		if err != nil {
			t.Fatalf("watch: %v", err)
		}
		defer stream.Close()

		beforeGroups := w28StatU64(pubDB.Stats(), "treedb.cache.cow.native_combiner_groups")

		const workers = 8
		txns := make([]*Transaction, workers)
		incFn := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))
		for i := 0; i < workers; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("begin tx %d: %v", i, err)
			}
			if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("acct-1"), incFn); err != nil {
				_ = tx.Abort()
				t.Fatalf("stage tx %d: %v", i, err)
			}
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
		for i, err := range errs {
			if err != nil {
				t.Fatalf("tx %d commit failed under active change stream: %v", i, err)
			}
		}
		if got := mustGetRebaseBalance(t, col, "acct-1"); got != 10+workers {
			t.Fatalf("acct-1 balance=%d, want %d", got, 10+workers)
		}
		if delta := w28StatU64(pubDB.Stats(), "treedb.cache.cow.native_combiner_groups") - beforeGroups; delta != 0 {
			t.Fatalf("expected active change stream to fail closed to standalone, got nativeGroups delta=%d", delta)
		}
	})

	t.Run("secondary_index_fails_closed", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		pubDB, mgr, _ := openTxnELRTestDBAt(t, dir, "unused", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "indexed_accounts",
			Indexes: []IndexDefinition{{Name: "by_balance", Field: "balance", ValueType: IndexValueInt64}},
		}); err != nil {
			t.Fatalf("create indexed collection: %v", err)
		}
		col, err := mgr.OpenCollection("indexed_accounts")
		if err != nil {
			t.Fatalf("open indexed collection: %v", err)
		}
		elrMustSeedBalance(t, mgr, "indexed_accounts", "acct-1", 10)

		beforeGroups := w28StatU64(pubDB.Stats(), "treedb.cache.cow.native_combiner_groups")

		const workers = 8
		txns := make([]*Transaction, workers)
		incFn := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))
		for i := 0; i < workers; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("begin tx %d: %v", i, err)
			}
			if _, _, err := tx.StageReadCommittedRebaseReadOnly("indexed_accounts", []byte("acct-1"), incFn); err != nil {
				_ = tx.Abort()
				t.Fatalf("stage tx %d: %v", i, err)
			}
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
		for i, err := range errs {
			if err != nil {
				t.Fatalf("tx %d commit failed on secondary-indexed collection: %v", i, err)
			}
		}
		if got := mustGetRebaseBalance(t, col, "acct-1"); got != 10+workers {
			t.Fatalf("acct-1 balance=%d, want %d", got, 10+workers)
		}
		if delta := w28StatU64(pubDB.Stats(), "treedb.cache.cow.native_combiner_groups") - beforeGroups; delta != 0 {
			t.Fatalf("expected secondary-indexed collection to fail closed to standalone, got nativeGroups delta=%d", delta)
		}
	})
}

func TestNativeWaveSameKeyRebase_PartialGuardFailureAndCrashRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, mgr, col := openTxnELRTestDBAt(t, dir, "accounts", true)

	const (
		workers      = 16
		initialAcct1 = int64(50)
		transferAmt  = int64(10)
	)
	errInsufficient := errors.New("insufficient funds")
	elrMustSeedBalance(t, mgr, "accounts", "acct-1", initialAcct1)
	for i := 0; i < workers; i++ {
		elrMustSeedBalance(t, mgr, "accounts", fmt.Sprintf("acct-%d", i+2), 0)
	}

	debitFn := rebaseAddDelta(-transferAmt, 0, errInsufficient)
	creditFn := rebaseAddDelta(transferAmt, 0, errors.New("unexpected underflow"))

	txns := make([]*Transaction, workers)
	for i := 0; i < workers; i++ {
		dstID := fmt.Sprintf("acct-%d", i+2)
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx %d: %v", i, err)
		}
		if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("acct-1"), debitFn); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage debit tx %d: %v", i, err)
		}
		if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte(dstID), creditFn); err != nil {
			_ = tx.Abort()
			t.Fatalf("stage credit tx %d: %v", i, err)
		}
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

	var committed, rejected int
	wantBalances := map[string]int64{}
	for i, err := range errs {
		dstID := fmt.Sprintf("acct-%d", i+2)
		switch {
		case err == nil:
			committed++
			wantBalances[dstID] = transferAmt
		case errors.Is(err, errInsufficient):
			rejected++
			wantBalances[dstID] = 0
		default:
			t.Fatalf("tx %d unexpected error: %v", i, err)
		}
	}
	if committed != 5 || rejected != 11 {
		t.Fatalf("committed=%d rejected=%d, want 5 committed and 11 rejected", committed, rejected)
	}

	acct1Bal := mustGetRebaseBalance(t, col, "acct-1")
	if acct1Bal != 0 {
		t.Fatalf("acct-1 balance=%d, want 0", acct1Bal)
	}
	wantBalances["acct-1"] = 0
	var total int64 = acct1Bal
	for i := 0; i < workers; i++ {
		dstID := fmt.Sprintf("acct-%d", i+2)
		bal := mustGetRebaseBalance(t, col, dstID)
		if bal != wantBalances[dstID] {
			t.Fatalf("%s balance=%d, want %d", dstID, bal, wantBalances[dstID])
		}
		total += bal
	}
	if total != initialAcct1 {
		t.Fatalf("balance conservation violated: total=%d, want %d", total, initialAcct1)
	}

	// Prove the combiner was not poisoned by running a follow-up wave.
	followTxns := make([]*Transaction, 8)
	incFn := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))
	for i := 0; i < len(followTxns); i++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("follow begin %d: %v", i, err)
		}
		if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("acct-1"), incFn); err != nil {
			_ = tx.Abort()
			t.Fatalf("follow stage %d: %v", i, err)
		}
		followTxns[i] = tx
	}
	start2 := make(chan struct{})
	var wg2 sync.WaitGroup
	wg2.Add(len(followTxns))
	followErrs := make([]error, len(followTxns))
	for i := 0; i < len(followTxns); i++ {
		go func(idx int) {
			defer wg2.Done()
			<-start2
			followErrs[idx] = followTxns[idx].Commit(ctx)
		}(i)
	}
	close(start2)
	wg2.Wait()
	for i, err := range followErrs {
		if err != nil {
			t.Fatalf("follow tx %d commit failed (combiner poisoned?): %v", i, err)
		}
	}
	wantBalances["acct-1"] = int64(len(followTxns))
	if got := mustGetRebaseBalance(t, col, "acct-1"); got != wantBalances["acct-1"] {
		t.Fatalf("follow acct-1 balance=%d, want %d", got, wantBalances["acct-1"])
	}

	// Simulate unclean crash recovery by copying dir BEFORE closing pubDB.
	_ = pubDB.Stats()
	crashDir := t.TempDir()
	w28CopyDirSkipLock(t, dir, crashDir)
	w28ReopenAndCheckBalances(t, crashDir, "accounts", wantBalances)
}

func BenchmarkHotKeyRebase_C32(b *testing.B) {
	ctx := context.Background()
	pubDB, mgr, col := openTxnELRTestDBAt(b, b.TempDir(), "accounts", true)
	elrMustSeedBalance(b, mgr, "accounts", "acct-1", 0)

	const concurrency = 32
	incFn := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))

	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

	var nextOp atomic.Int64
	start := time.Now()
	b.ResetTimer()
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for g := 0; g < concurrency; g++ {
		go func() {
			defer wg.Done()
			for {
				if nextOp.Add(1) > int64(b.N) {
					return
				}
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					b.Errorf("begin: %v", err)
					return
				}
				if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("acct-1"), incFn); err != nil {
					_ = tx.Abort()
					b.Errorf("stage: %v", err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					b.Errorf("commit: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	b.StopTimer()

	after := pubDB.Stats()
	groupsDelta := w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
	coalescedDelta := w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced

	if got := mustGetRebaseBalance(b, col, "acct-1"); got != int64(b.N) {
		b.Fatalf("final balance=%d, want %d", got, b.N)
	}
	if elapsed > 0 {
		b.ReportMetric(float64(b.N)/elapsed.Seconds(), "TPS")
	}
	b.ReportMetric(float64(groupsDelta), "nativeGroups")
	b.ReportMetric(float64(coalescedDelta), "nativeCoalescedCommits")
}
