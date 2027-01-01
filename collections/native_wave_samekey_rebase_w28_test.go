package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/txnhistory"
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
		// at the commit barrier so they enter the same flat-combiner wave. Retry a
		// few short waves if scheduler jitter on busy CI runners drains a single
		// burst serially without overlap.
		incFn := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))
		wantBal := initialBal
		var groupsDelta, coalescedDelta uint64
		for attempt := 0; attempt < 20; attempt++ {
			txns := make([]*Transaction, workers)
			for i := 0; i < workers; i++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					t.Fatalf("attempt %d begin tx %d: %v", attempt, i, err)
				}
				if _, _, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("acct-1"), incFn); err != nil {
					_ = tx.Abort()
					t.Fatalf("attempt %d stage rebase tx %d: %v", attempt, i, err)
				}
				txns[i] = tx
			}

			var ready sync.WaitGroup
			ready.Add(workers)
			start := make(chan struct{})
			errs := make([]error, workers)
			var wg sync.WaitGroup
			wg.Add(workers)
			for i := 0; i < workers; i++ {
				go func(idx int) {
					defer wg.Done()
					ready.Done()
					<-start
					errs[idx] = txns[idx].Commit(ctx)
				}(i)
			}
			ready.Wait()
			close(start)
			wg.Wait()

			for i, err := range errs {
				if err != nil {
					t.Fatalf("attempt %d tx %d commit failed: %v", attempt, i, err)
				}
			}

			wantBal += workers
			if got := mustGetRebaseBalance(t, col, "acct-1"); got != wantBal {
				t.Fatalf("attempt %d acct-1 balance=%d, want %d", attempt, got, wantBal)
			}

			after := pubDB.Stats()
			groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
			coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
			if groupsDelta > 0 && coalescedDelta > 0 {
				break
			}
		}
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

func TestNativeWaveSameKeyRebase_TemplateV1AndRawJSONFallback(t *testing.T) {
	t.Run("td1d_coalesces_and_replays", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		pubDB, mgr, _ := openTxnELRTestDBAt(t, dir, "unused", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "tpl_accounts",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("create template-v1 collection: %v", err)
		}
		col, err := mgr.OpenCollection("tpl_accounts")
		if err != nil {
			t.Fatalf("open template-v1 collection: %v", err)
		}
		seedDoc, sErr := EncodeTemplateV1DocumentJSON([]byte(`{"balance":100}`))
		if sErr != nil {
			t.Fatalf("encode template-v1 seed: %v", sErr)
		}
		if _, err := col.Insert([]byte("acct-1"), seedDoc); err != nil {
			t.Fatalf("seed acct-1: %v", err)
		}

		// Confirm the seeded TemplateV1 collection actually carries 2 domains ("primary", "templates").
		backend, bErr := pubDB.NativeSemanticBackend()
		if bErr != nil {
			t.Fatalf("native semantic backend: %v", bErr)
		}
		capCut, cErr := backend.CaptureNativeSemanticState()
		if cErr != nil {
			t.Fatalf("capture native state: %v", cErr)
		}
		ev, ok := capCut.State().(*nativeEngineVersion)
		if !ok || ev == nil {
			_ = capCut.Close()
			t.Fatal("expected *nativeEngineVersion")
		}
		named, nok := ev.names.Get("tpl_accounts")
		_ = capCut.Close()
		if !nok || named == nil || named.domains.Len() != 2 {
			t.Fatalf("expected TemplateV1 collection with 2 domains (primary + templates), got nok=%v len=%v", !nok, func() int {
				if named == nil {
					return 0
				}
				return named.domains.Len()
			}())
		}

		const workers = 16
		mats := make([]*StoredDocumentJSONMaterializer, workers)
		patches := []TemplateV1FieldPatch{PatchIncInt64("balance", 1)}
		for i := 0; i < workers; i++ {
			mat, mErr := col.NewStoredDocumentJSONMaterializer()
			if mErr != nil {
				t.Fatalf("materializer %d: %v", i, mErr)
			}
			mats[i] = mat
			defer func(m *StoredDocumentJSONMaterializer) { _ = m.Close() }(mat)
		}

		before := pubDB.Stats()
		beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
		beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

		wantBal := int64(100)
		var groupsDelta, coalescedDelta uint64
		for attempt := 0; attempt < 20; attempt++ {
			txns := make([]*Transaction, workers)
			for i := 0; i < workers; i++ {
				mat := mats[i]
				tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if bErr != nil {
					t.Fatalf("attempt %d begin tx %d: %v", attempt, i, bErr)
				}
				rbFn := func(liveDoc []byte) ([]byte, bool, error) {
					return mat.PatchTemplateV1Document(liveDoc, patches)
				}
				if _, _, sErr := tx.StageReadCommittedRebaseReadOnly("tpl_accounts", []byte("acct-1"), rbFn); sErr != nil {
					_ = tx.Abort()
					t.Fatalf("attempt %d stage template-v1 tx %d: %v", attempt, i, sErr)
				}
				txns[i] = tx
			}

			var ready sync.WaitGroup
			ready.Add(workers)
			start := make(chan struct{})
			errs := make([]error, workers)
			var wg sync.WaitGroup
			wg.Add(workers)
			for i := 0; i < workers; i++ {
				go func(idx int) {
					defer wg.Done()
					ready.Done()
					<-start
					errs[idx] = txns[idx].Commit(ctx)
				}(i)
			}
			ready.Wait()
			close(start)
			wg.Wait()
			for i, cErr := range errs {
				if cErr != nil {
					t.Fatalf("attempt %d template-v1 tx %d commit failed: %v", attempt, i, cErr)
				}
			}

			wantBal += workers
			gotStored, err := col.Get([]byte("acct-1"))
			if err != nil {
				t.Fatalf("attempt %d get acct-1: %v", attempt, err)
			}
			gotJSON, err := mats[0].MaterializeJSONInto(nil, gotStored)
			if err != nil {
				t.Fatalf("attempt %d materialize acct-1 %q: %v", attempt, string(gotStored), err)
			}
			if got := decodeRebaseBalance(t, gotJSON); got != wantBal {
				t.Fatalf("attempt %d acct-1 balance=%d, want %d", attempt, got, wantBal)
			}

			after := pubDB.Stats()
			groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
			coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
			if groupsDelta > 0 && coalescedDelta > 0 {
				break
			}
		}
		t.Logf("template-v1 hot-key rebase wave stats: groups=%d coalesced=%d", groupsDelta, coalescedDelta)
		if groupsDelta == 0 || coalescedDelta == 0 {
			t.Fatalf("expected TemplateV1 same-key rebase coalescing, got groups=%d coalesced=%d", groupsDelta, coalescedDelta)
		}

		crashDir := t.TempDir()
		w28CopyDirSkipLock(t, dir, crashDir)
		reopenDB, rErr := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, crashDir))
		if rErr != nil {
			t.Fatalf("reopen template-v1 db: %v", rErr)
		}
		defer func() { _ = reopenDB.Close() }()
		reopenBackend, bErr := reopenDB.NativeSemanticBackend()
		if bErr != nil {
			t.Fatalf("reopen template-v1 backend: %v", bErr)
		}
		reopenMgr := NewCollectionManager(reopenBackend)
		defer func() { _ = reopenMgr.Close() }()
		reopenCol, oErr := reopenMgr.OpenCollection("tpl_accounts")
		if oErr != nil {
			t.Fatalf("reopen template-v1 collection: %v", oErr)
		}
		reopenMat, rmErr := reopenCol.NewStoredDocumentJSONMaterializer()
		if rmErr != nil {
			t.Fatalf("reopen template-v1 materializer: %v", rmErr)
		}
		defer func() { _ = reopenMat.Close() }()
		reopenStored, gErr := reopenCol.Get([]byte("acct-1"))
		if gErr != nil {
			t.Fatalf("reopen get acct-1: %v", gErr)
		}
		reopenJSON, mErr := reopenMat.MaterializeJSONInto(nil, reopenStored)
		if mErr != nil {
			t.Fatalf("reopen materialize acct-1: %v", mErr)
		}
		if got := decodeRebaseBalance(t, reopenJSON); got != wantBal {
			t.Fatalf("after WAL replay reopen tpl_accounts acct-1: balance=%d, want %d", got, wantBal)
		}
	})

	t.Run("raw_json_return_falls_back_cleanly", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "unused", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    "tpl_raw",
			Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
		}); err != nil {
			t.Fatalf("create tpl_raw: %v", err)
		}
		col, err := mgr.OpenCollection("tpl_raw")
		if err != nil {
			t.Fatalf("open tpl_raw: %v", err)
		}
		seedDoc, sErr := EncodeTemplateV1DocumentJSON([]byte(`{"balance":50}`))
		if sErr != nil {
			t.Fatalf("encode template-v1 seed: %v", sErr)
		}
		if _, err := col.Insert([]byte("acct-1"), seedDoc); err != nil {
			t.Fatalf("seed acct-1: %v", err)
		}

		// Return raw JSON (not TD1D) from callback during wave rebase;
		// RebaseWavePoint must reject it cleanly to standalone fallback.
		const workers = 4
		txns := make([]*Transaction, workers)
		rawJSONFn := func(liveDoc []byte) ([]byte, bool, error) {
			mat, mErr := col.NewStoredDocumentJSONMaterializer()
			if mErr != nil {
				return nil, false, mErr
			}
			defer func() { _ = mat.Close() }()
			if len(liveDoc) >= 4 && string(liveDoc[:4]) == "TD1D" {
				raw, err := mat.MaterializeJSONInto(nil, liveDoc)
				if err != nil {
					return nil, false, err
				}
				return rebaseAddDelta(1, 0, nil)(raw)
			}
			return rebaseAddDelta(1, 0, nil)(liveDoc)
		}
		for i := 0; i < workers; i++ {
			tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if bErr != nil {
				t.Fatalf("begin tx %d: %v", i, bErr)
			}
			if _, _, sErr := tx.StageReadCommittedRebaseReadOnly("tpl_raw", []byte("acct-1"), rawJSONFn); sErr != nil {
				_ = tx.Abort()
				t.Fatalf("stage tx %d: %v", i, sErr)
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
		for i, cErr := range errs {
			if cErr == nil {
				t.Fatalf("raw-json fallback tx %d unexpectedly succeeded on TemplateV1 collection", i)
			}
			if !strings.Contains(cErr.Error(), "template-v1 insert requires template input envelope") {
				t.Fatalf("raw-json fallback tx %d unexpected error: %v", i, cErr)
			}
		}
		checkMat, cmErr := col.NewStoredDocumentJSONMaterializer()
		if cmErr != nil {
			t.Fatalf("check materializer: %v", cmErr)
		}
		defer func() { _ = checkMat.Close() }()
		gotStored, gErr := col.Get([]byte("acct-1"))
		if gErr != nil {
			t.Fatalf("get acct-1: %v", gErr)
		}
		gotJSON, mErr := checkMat.MaterializeJSONInto(nil, gotStored)
		if mErr != nil {
			t.Fatalf("materialize acct-1: %v", mErr)
		}
		if got := decodeRebaseBalance(t, gotJSON); got != 50 {
			t.Fatalf("acct-1 balance=%d after rejected raw-json callbacks, want 50", got)
		}
	})
}

func TestNativeWaveSameKeyRebase_BatchAttemptReleaseAndCleanup(t *testing.T) {
	ctx := context.Background()
	pubDB, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
	const (
		initialBal = int64(100)
		workers    = 16
	)
	elrMustSeedBalance(t, mgr, "accounts", "acct-1", initialBal)

	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

	var releaseCount, cleanupCount atomic.Int64
	ids := [][]byte{[]byte("acct-1")}
	addOne := rebaseAddDelta(1, 0, errors.New("unexpected underflow"))
	applyFn := func(_ int, doc []byte) ([]byte, bool, error) {
		return addOne(doc)
	}
	var commitFnTxTotal, totalWorkers int64
	var groupsDelta, coalescedDelta uint64
	for attempt := 0; attempt < 20; attempt++ {
		var commitFnRan [workers]atomic.Bool
		var txReleases, txCleanups [workers]atomic.Int64
		txns := make([]*Transaction, workers)
		for i := 0; i < workers; i++ {
			txIdx := i
			commitFn := func(_ int, doc []byte) ([]byte, bool, error) {
				commitFnRan[txIdx].Store(true)
				return addOne(doc)
			}
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("attempt %d begin tx %d: %v", attempt, i, err)
			}
			if _, err := tx.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
				"accounts",
				ids,
				applyFn,
				commitFn,
				func() {
					txReleases[txIdx].Add(1)
					releaseCount.Add(1)
				},
				func() {
					txCleanups[txIdx].Add(1)
					cleanupCount.Add(1)
				},
			); err != nil {
				_ = tx.Abort()
				t.Fatalf("attempt %d stage batch tx %d: %v", attempt, i, err)
			}
			txns[i] = tx
		}

		var ready sync.WaitGroup
		ready.Add(workers)
		start := make(chan struct{})
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				ready.Done()
				<-start
				errs[idx] = txns[idx].Commit(ctx)
			}(i)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("attempt %d batch tx %d commit failed: %v", attempt, i, err)
			}
		}
		totalWorkers += workers
		if got := mustGetRebaseBalance(t, col, "acct-1"); got != initialBal+totalWorkers {
			t.Fatalf("attempt %d acct-1 balance=%d, want %d", attempt, got, initialBal+totalWorkers)
		}
		for i := 0; i < workers; i++ {
			if txCleanups[i].Load() < 1 {
				t.Fatalf("attempt %d tx %d cleanupCount=%d, want >= 1", attempt, i, txCleanups[i].Load())
			}
			if commitFnRan[i].Load() {
				commitFnTxTotal++
				if txReleases[i].Load() < 1 {
					t.Fatalf("attempt %d tx %d releaseCount=%d after commitFn ran, want >= 1", attempt, i, txReleases[i].Load())
				}
			}
		}
		after := pubDB.Stats()
		groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
		coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
		if groupsDelta > 0 && coalescedDelta > 0 {
			break
		}
	}
	t.Logf("batch attempt-release wave stats: groups=%d coalesced=%d commitFnTx=%d releases=%d cleanups=%d",
		groupsDelta, coalescedDelta, commitFnTxTotal, releaseCount.Load(), cleanupCount.Load())
	if groupsDelta == 0 || coalescedDelta == 0 {
		t.Fatalf("expected multi-row batch wave coalescing, got groups=%d coalesced=%d", groupsDelta, coalescedDelta)
	}
}

func TestNativeWaveSameKeyRebase_MultiTableUpdateAndInsert(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, mgr, accountsCol := openTxnELRTestDBAt(t, dir, "accounts", true)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
		t.Fatalf("create transfers: %v", err)
	}
	transfersCol, err := mgr.OpenCollection("transfers")
	if err != nil {
		t.Fatalf("open transfers: %v", err)
	}

	const (
		initialBal = int64(1000)
		workers    = 16
		delta      = int64(10)
	)
	elrMustSeedBalance(t, mgr, "accounts", "acct-1", initialBal)

	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

	var releaseCount, cleanupCount atomic.Int64
	ids := [][]byte{[]byte("acct-1")}
	addDelta := rebaseAddDelta(delta, 0, errors.New("unexpected underflow"))
	applyFn := func(_ int, doc []byte) ([]byte, bool, error) {
		return addDelta(doc)
	}
	wantAcct := initialBal
	wantTransfers := make(map[string]int64, workers)
	var commitFnTxCount int64
	var groupsDelta, coalescedDelta uint64
	for attempt := 0; attempt < 20; attempt++ {
		var commitFnRan [workers]atomic.Bool
		var txReleases, txCleanups [workers]atomic.Int64
		txns := make([]*Transaction, workers)
		for i := 0; i < workers; i++ {
			txIdx := i
			commitFn := func(_ int, doc []byte) ([]byte, bool, error) {
				commitFnRan[txIdx].Store(true)
				return addDelta(doc)
			}
			tx, bErr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if bErr != nil {
				t.Fatalf("attempt %d begin tx %d: %v", attempt, i, bErr)
			}
			if _, sErr := tx.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
				"accounts",
				ids,
				applyFn,
				commitFn,
				func() {
					txReleases[txIdx].Add(1)
					releaseCount.Add(1)
				},
				func() {
					txCleanups[txIdx].Add(1)
					cleanupCount.Add(1)
				},
			); sErr != nil {
				_ = tx.Abort()
				t.Fatalf("attempt %d stage accounts tx %d: %v", attempt, i, sErr)
			}
			id := fmt.Sprintf("tx-%d-%d", attempt, i)
			txDoc := fmt.Sprintf(`{"balance":%d,"seq":%d}`, delta, i)
			if _, iErr := tx.Insert("transfers", []byte(id), []byte(txDoc)); iErr != nil {
				_ = tx.Abort()
				t.Fatalf("attempt %d insert transfer tx %d: %v", attempt, i, iErr)
			}
			txns[i] = tx
		}

		var ready sync.WaitGroup
		ready.Add(workers)
		start := make(chan struct{})
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				ready.Done()
				<-start
				errs[idx] = txns[idx].Commit(ctx)
			}(i)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		for i, cErr := range errs {
			if cErr != nil {
				t.Fatalf("attempt %d multi-table tx %d commit failed: %v", attempt, i, cErr)
			}
		}

		wantAcct += workers * delta
		if got := mustGetRebaseBalance(t, accountsCol, "acct-1"); got != wantAcct {
			t.Fatalf("attempt %d accounts acct-1 balance=%d, want %d", attempt, got, wantAcct)
		}
		for i := 0; i < workers; i++ {
			id := fmt.Sprintf("tx-%d-%d", attempt, i)
			if got := mustGetRebaseBalance(t, transfersCol, id); got != delta {
				t.Fatalf("attempt %d transfers %s balance=%d, want %d", attempt, id, got, delta)
			}
			wantTransfers[id] = delta
			if txCleanups[i].Load() < 1 {
				t.Fatalf("attempt %d tx %d cleanupCount=%d, want >= 1", attempt, i, txCleanups[i].Load())
			}
			if commitFnRan[i].Load() {
				commitFnTxCount++
				if txReleases[i].Load() < 1 {
					t.Fatalf("attempt %d tx %d releaseCount=%d after commitFn ran, want >= 1", attempt, i, txReleases[i].Load())
				}
			}
		}
		after := pubDB.Stats()
		groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
		coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
		if groupsDelta > 0 && coalescedDelta > 0 {
			break
		}
	}
	t.Logf("multi-table UPDATE+INSERT wave stats: groups=%d coalesced=%d commitFnTx=%d releases=%d cleanups=%d",
		groupsDelta, coalescedDelta, commitFnTxCount, releaseCount.Load(), cleanupCount.Load())
	if groupsDelta == 0 || coalescedDelta == 0 {
		t.Fatalf("expected multi-table UPDATE+INSERT wave coalescing, got groups=%d coalesced=%d", groupsDelta, coalescedDelta)
	}

	crashDir := t.TempDir()
	w28CopyDirSkipLock(t, dir, crashDir)
	w28ReopenAndCheckBalances(t, crashDir, "accounts", map[string]int64{"acct-1": wantAcct})
	w28ReopenAndCheckBalances(t, crashDir, "transfers", wantTransfers)
}

func TestNativeWaveSameKeyRebase_SharedMutableOutputBufferDoesNotClobber(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	pubDB, mgr, col := openTxnELRTestDBAt(t, dir, "accounts", true)
	const (
		initialAcct1 = int64(100)
		initialAcct2 = int64(200)
		deltaAcct1   = int64(1)
		deltaAcct2   = int64(10)
		workers      = 16
	)
	elrMustSeedBalance(t, mgr, "accounts", "acct-1", initialAcct1)
	elrMustSeedBalance(t, mgr, "accounts", "acct-2", initialAcct2)

	before := pubDB.Stats()
	beforeGroups := w28StatU64(before, "treedb.cache.cow.native_combiner_groups")
	beforeCoalesced := w28StatU64(before, "treedb.cache.cow.native_combiner_coalesced_commits")

	// StageReadCommittedRebase (!readOnly) allows callbacks to reuse a mutable
	// scratch output buffer across calls. RebaseWavePoint must clone newDoc
	// before retaining it in trialWorkingDocs/memberRebasedDocs so key 2's
	// write never clobbers key 1's published doc or WAL payload.
	wantAcct1 := initialAcct1
	wantAcct2 := initialAcct2
	var groupsDelta, coalescedDelta uint64
	for attempt := 0; attempt < 20; attempt++ {
		txns := make([]*Transaction, workers)
		for i := 0; i < workers; i++ {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("attempt %d begin tx %d: %v", attempt, i, err)
			}
			scratch := make([]byte, 0, 128)
			makeFn := func(tag string, delta int64) TxnReadCommittedRebaseFunc {
				return func(doc []byte) ([]byte, bool, error) {
					var a elrAccount
					if err := json.Unmarshal(doc, &a); err != nil {
						return nil, false, err
					}
					// Always overwrite the exact same backing array from index 0.
					scratch = scratch[:0]
					scratch = append(scratch, `{"balance":`...)
					scratch = strconv.AppendInt(scratch, a.Balance+delta, 10)
					scratch = append(scratch, `,"tag":"`...)
					scratch = append(scratch, tag...)
					scratch = append(scratch, `"}`...)
					return scratch, true, nil
				}
			}
			if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("acct-1"), makeFn("k1", deltaAcct1)); err != nil {
				_ = tx.Abort()
				t.Fatalf("attempt %d stage acct-1 tx %d: %v", attempt, i, err)
			}
			if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("acct-2"), makeFn("k2-longer", deltaAcct2)); err != nil {
				_ = tx.Abort()
				t.Fatalf("attempt %d stage acct-2 tx %d: %v", attempt, i, err)
			}
			txns[i] = tx
		}

		var ready sync.WaitGroup
		ready.Add(workers)
		start := make(chan struct{})
		errs := make([]error, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()
				ready.Done()
				<-start
				errs[idx] = txns[idx].Commit(ctx)
			}(i)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("attempt %d tx %d commit failed: %v", attempt, i, err)
			}
		}

		wantAcct1 += workers * deltaAcct1
		wantAcct2 += workers * deltaAcct2
		doc1, err := col.Get([]byte("acct-1"))
		if err != nil {
			t.Fatalf("attempt %d get acct-1: err=%v", attempt, err)
		}
		doc2, err := col.Get([]byte("acct-2"))
		if err != nil {
			t.Fatalf("attempt %d get acct-2: err=%v", attempt, err)
		}
		if !strings.Contains(string(doc1), `"tag":"k1"`) {
			t.Fatalf("attempt %d acct-1 doc clobbered: %s", attempt, string(doc1))
		}
		if !strings.Contains(string(doc2), `"tag":"k2-longer"`) {
			t.Fatalf("attempt %d acct-2 doc clobbered: %s", attempt, string(doc2))
		}
		if got := elrDecodeBalance(t, doc1); got != wantAcct1 {
			t.Fatalf("attempt %d acct-1 balance=%d, want %d (doc=%s)", attempt, got, wantAcct1, string(doc1))
		}
		if got := elrDecodeBalance(t, doc2); got != wantAcct2 {
			t.Fatalf("attempt %d acct-2 balance=%d, want %d (doc=%s)", attempt, got, wantAcct2, string(doc2))
		}

		after := pubDB.Stats()
		groupsDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_groups") - beforeGroups
		coalescedDelta = w28StatU64(after, "treedb.cache.cow.native_combiner_coalesced_commits") - beforeCoalesced
		if groupsDelta > 0 && coalescedDelta > 0 {
			break
		}
	}
	t.Logf("shared mutable output buffer wave stats: groups=%d coalesced=%d", groupsDelta, coalescedDelta)
	if groupsDelta == 0 || coalescedDelta == 0 {
		t.Fatalf("expected shared-buffer rebase wave coalescing, got groups=%d coalesced=%d", groupsDelta, coalescedDelta)
	}

	crashDir := t.TempDir()
	w28CopyDirSkipLock(t, dir, crashDir)
	w28ReopenAndCheckBalances(t, crashDir, "accounts", map[string]int64{
		"acct-1": wantAcct1,
		"acct-2": wantAcct2,
	})
}

func runBenchmarkHotKeyRebaseC32(b *testing.B, opts treedb.Options) {
	ctx := context.Background()
	pubDB, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("open semantic db: %v", err)
	}
	defer func() {
		if closeErr := pubDB.Close(); closeErr != nil {
			b.Errorf("close db: %v", closeErr)
		}
	}()
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		if closeErr := mgr.Close(); closeErr != nil {
			b.Errorf("close manager: %v", closeErr)
		}
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "accounts"}); err != nil {
		b.Fatalf("create accounts: %v", err)
	}
	col, err := mgr.OpenCollection("accounts")
	if err != nil {
		b.Fatalf("open accounts: %v", err)
	}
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

func BenchmarkHotKeyRebase_C32(b *testing.B) {
	b.Run("Durable", func(b *testing.B) {
		runBenchmarkHotKeyRebaseC32(b, treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, b.TempDir()))
	})
	b.Run("RelaxedSync", func(b *testing.B) {
		opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, b.TempDir())
		opts.Durability = treedb.DurabilityWALOnRelaxed
		runBenchmarkHotKeyRebaseC32(b, opts)
	})
}

func TestWaveRebasePlanIndex_LimitsDuplicatesAndLargeLookup(t *testing.T) {
	const (
		inc uint64 = 7
		n          = 128
	)
	ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1}
	mutations := make([]memtable.COWMutation, n)
	entries := make([]nativeWaveRebaseEntry, n)
	effects := make([]txnhistory.Effect, n+1)
	deps := make([]txnhistory.Effect, n+1)
	rebasedDocs := make([]backenddb.NativeWaveRebasedDoc, n)
	for i := 0; i < n; i++ {
		k := []byte(fmt.Sprintf("acct-%04d", i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"balance":1000}`, i))
		nextDoc := []byte(fmt.Sprintf(`{"id":%d,"balance":%d}`, i, 100000+i+1))
		mutations[i] = memtable.COWMutation{Key: k, Value: doc, Flags: node.FlagInline}
		entries[i] = nativeWaveRebaseEntry{incarnation: inc, key: k, stagedDoc: doc}
		effects[i] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k}
		deps[i] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: k}
		rebasedDocs[i] = backenddb.NativeWaveRebasedDoc{Incarnation: inc, Key: k, Doc: nextDoc}
	}
	nonRebKey := []byte("acct-nonreb")
	effects[n] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: nonRebKey}
	deps[n] = txnhistory.Effect{Kind: txnhistory.PointEffect, Namespace: ns, Key: nonRebKey}

	newBindings := func() []nativeJSONTxnBinding {
		bs := make([]nativeJSONTxnBinding, 1)
		bs[0].name = "accounts"
		bs[0].incarnation = inc
		bs[0].probe.meta = CollectionMeta{Options: CollectionOptions{DocumentFormat: DocumentFormatJSON}}
		bs[0].plan = &nativeJSONLogicalInsert{mutations: mutations}
		return bs
	}
	members := []commitlog.CompositeMutationMember{{
		Kind:          commitlog.CommandKindCollectionUpdateBatchByID,
		Incarnation:   inc,
		PayloadFormat: commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
	}}

	// 1. Over the 4,096 combiner effect limit -> skips plan construction cleanly.
	tooManyEffects := make([]txnhistory.Effect, nativeWaveRebaseMaxGroupEntries+1)
	ntxOver := &NativeJSONTxn{
		bindings:          newBindings(),
		count:             1,
		waveRebaseEntries: entries,
		dependencies:      deps,
	}
	if plan := ntxOver.buildWaveRebasePlanLocked(tooManyEffects, members); plan != nil {
		t.Fatalf("expected nil wave rebase plan when len(effects) > %d", nativeWaveRebaseMaxGroupEntries)
	}

	// 2. Duplicate (incarnation, key) in waveRebaseEntries -> fails closed (nil).
	dupEntries := append(append([]nativeWaveRebaseEntry(nil), entries...), entries[0])
	ntxDup := &NativeJSONTxn{
		bindings:          newBindings(),
		count:             1,
		waveRebaseEntries: dupEntries,
		dependencies:      deps,
	}
	if plan := ntxDup.buildWaveRebasePlanLocked(effects, members); plan != nil {
		t.Fatalf("expected nil wave rebase plan on duplicate (incarnation, key)")
	}

	// 3. Large eligible sorted batch (>8 keys) -> uses zero-map sortedSpan and resolves flags/lookups accurately.
	ntxOK := &NativeJSONTxn{
		bindings:          newBindings(),
		count:             1,
		waveRebaseEntries: entries,
		dependencies:      deps,
	}
	plan := ntxOK.buildWaveRebasePlanLocked(effects, members)
	if plan == nil {
		t.Fatalf("expected non-nil wave rebase plan for %d eligible keys", n)
	}
	if !plan.hasSortedSpan[0] || plan.sortedSpan[0] != [2]int{0, n} || plan.entryIndex[0] != nil {
		t.Fatalf("sorted >8 batch expected sortedSpan=[0 %d] nil map, got hasSorted=%v span=%v mapLen=%d", n, plan.hasSortedSpan[0], plan.sortedSpan[0], len(plan.entryIndex[0]))
	}
	// 3b. Unsorted >8 batch falls back to O(1) entryIndex map.
	unsortedEntries := append(entries[:0:0], entries...)
	unsortedEntries[0], unsortedEntries[n-1] = unsortedEntries[n-1], unsortedEntries[0]
	ntxUnsorted := &NativeJSONTxn{
		bindings:          newBindings(),
		count:             1,
		waveRebaseEntries: unsortedEntries,
		dependencies:      deps,
	}
	planUnsorted := ntxUnsorted.buildWaveRebasePlanLocked(effects, members)
	if planUnsorted == nil || planUnsorted.entryIndex[0] == nil || len(planUnsorted.entryIndex[0]) != n {
		t.Fatalf("unsorted >8 batch expected entryIndex[0] len=%d, got plan=%v len=%d", n, planUnsorted != nil, func() int {
			if planUnsorted == nil {
				return 0
			}
			return len(planUnsorted.entryIndex[0])
		}())
	}
	for i := 0; i < n; i++ {
		if !plan.effectFlags[i] || !plan.depFlags[i] {
			t.Fatalf("expected effectFlags[%d] and depFlags[%d] true", i, i)
		}
	}
	if plan.effectFlags[n] || plan.depFlags[n] {
		t.Fatalf("expected non-rebasable trailing effect/dep flags false")
	}
	grp := &nativeJSONLogicalGroup{bindings: newBindings(), count: 1, custody: new(nativeMutationCustody), rebase: plan}
	if got := grp.findWaveRebaseEntry(inc, entries[n-1].key); got == nil || !bytes.Equal(got.key, entries[n-1].key) {
		t.Fatalf("findWaveRebaseEntry missed last key: %+v", got)
	}
	if got := grp.findWaveRebaseEntry(inc, nonRebKey); got != nil {
		t.Fatalf("findWaveRebaseEntry unexpectedly matched non-rebasable key: %+v", got)
	}

	// 4. StageWaveRebasedIntent with >8 rebasedDocs rewrites every key accurately via O(1) index.
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = pubDB.Close() }()
	rawDB, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native backend: %v", err)
	}
	wantDocs := make([]commitlog.CollectionDocument, n)
	for i := 0; i < n; i++ {
		wantDocs[i] = commitlog.CollectionDocument{ID: rebasedDocs[i].Key, Document: rebasedDocs[i].Doc}
	}
	wantPayload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("accounts", wantDocs)
	if err != nil {
		t.Fatalf("encode want payload: %v", err)
	}
	origPayload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("accounts", []commitlog.CollectionDocument{{ID: mutations[0].Key, Document: mutations[0].Value}})
	if err != nil {
		t.Fatalf("encode orig payload: %v", err)
	}
	intent, err := rawDB.NewTrustedCommandWALIntent(commitlog.CommandKindCollectionUpdateBatchByID, commitlog.CommandScopeCollection, commitlog.PayloadFormatCollectionUpdateBatchByIDV1, origPayload)
	if err != nil {
		t.Fatalf("new intent: %v", err)
	}
	defer intent.Release()
	backup, changed, err := grp.StageWaveRebasedIntent(intent, rebasedDocs)
	if err != nil || !changed {
		t.Fatalf("StageWaveRebasedIntent changed=%v err=%v", changed, err)
	}
	if got := intent.PayloadBytes(); got != len(wantPayload) {
		t.Fatalf("rebased payload bytes=%d, want %d", got, len(wantPayload))
	}
	intent.RestoreTrustedPayload(backup)
	if got := intent.PayloadBytes(); got != len(origPayload) {
		t.Fatalf("restored payload bytes=%d, want %d", got, len(origPayload))
	}
	// Verify a single missing/mismatched rebased doc changes length distinctly (all keys matched).
	partialBackup, partialChanged, err := grp.StageWaveRebasedIntent(intent, rebasedDocs[:n-1])
	if err != nil || !partialChanged {
		t.Fatalf("StageWaveRebasedIntent(partial) changed=%v err=%v", partialChanged, err)
	}
	if got := intent.PayloadBytes(); got >= len(wantPayload) {
		t.Fatalf("partial rebased payload bytes=%d, want < %d", got, len(wantPayload))
	}
	intent.RestoreTrustedPayload(partialBackup)
}
