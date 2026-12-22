package collections

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
)

func openTxnGroupCommitTestDB(t testing.TB, colName string) (*treedb.DB, *CollectionManager, *Collection) {
	t.Helper()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
	if err != nil {
		t.Fatalf("open semantic db: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	t.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: colName}); err != nil {
		t.Fatalf("create collection %q: %v", colName, err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("open collection %q: %v", colName, err)
	}
	return pubDB, mgr, col
}

func txnGroupCommitStatUint64(t testing.TB, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func TestTxnGroupCommit(t *testing.T) {
	cases := []struct {
		name       string
		goroutines int
		waves      int
	}{
		{name: "16g_x_4w", goroutines: 16, waves: 4},
		{name: "32g_x_4w", goroutines: 32, waves: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pubDB, mgr, _ := openTxnGroupCommitTestDB(t, "gc_rows")
			ctx := context.Background()

			before := pubDB.Stats()
			totalCommits := uint64(tc.goroutines * tc.waves)

			errCh := make(chan error, int(totalCommits))
			for wave := 0; wave < tc.waves; wave++ {
				ready := make(chan struct{})
				var readyCount atomic.Int64
				start := make(chan struct{})
				var wg sync.WaitGroup
				wg.Add(tc.goroutines)
				for g := 0; g < tc.goroutines; g++ {
					g := g
					go func() {
						defer wg.Done()
						id := []byte(fmt.Sprintf("w%d-g%d", wave, g))
						doc := []byte(fmt.Sprintf(`{"_id":%q,"w":%d,"g":%d}`, string(id), wave, g))
						tx, err := mgr.BeginTransaction()
						if err != nil {
							errCh <- fmt.Errorf("begin w=%d g=%d: %w", wave, g, err)
							return
						}
						if _, err := tx.Insert("gc_rows", id, doc); err != nil {
							_ = tx.Abort()
							errCh <- fmt.Errorf("insert w=%d g=%d: %w", wave, g, err)
							return
						}
						if readyCount.Add(1) == int64(tc.goroutines) {
							close(ready)
						}
						<-start
						if err := tx.Commit(ctx); err != nil {
							errCh <- fmt.Errorf("commit w=%d g=%d: %w", wave, g, err)
						}
					}()
				}
				<-ready
				close(start)
				wg.Wait()
			}
			close(errCh)
			for err := range errCh {
				t.Errorf("concurrent txn error: %v", err)
			}

			after := pubDB.Stats()
			syncsDelta := txnGroupCommitStatUint64(t, after, "treedb.command_wal.group_commit.syncs_total") -
				txnGroupCommitStatUint64(t, before, "treedb.command_wal.group_commit.syncs_total")
			groupsDelta := txnGroupCommitStatUint64(t, after, "treedb.command_wal.group_commit.groups_total") -
				txnGroupCommitStatUint64(t, before, "treedb.command_wal.group_commit.groups_total")
			soloDelta := txnGroupCommitStatUint64(t, after, "treedb.command_wal.group_commit.bypass.reason.solo_durable_sync_total") -
				txnGroupCommitStatUint64(t, before, "treedb.command_wal.group_commit.bypass.reason.solo_durable_sync_total")

			t.Logf("totalCommits=%d syncs_total=%d groups_total=%d solo_durable_sync_total=%d ratio=%.3f",
				totalCommits, syncsDelta, groupsDelta, soloDelta, float64(syncsDelta)/float64(totalCommits))

			if syncsDelta == 0 {
				t.Fatalf("expected non-zero syncs_total, got 0")
			}
			if syncsDelta >= totalCommits {
				t.Fatalf("expected multi-tx group commit (syncs_total < totalCommits): syncs_total=%d totalCommits=%d groups_total=%d solo=%d",
					syncsDelta, totalCommits, groupsDelta, soloDelta)
			}
			if groupsDelta == 0 {
				t.Fatalf("expected groups_total > 0, got 0 (syncs_total=%d totalCommits=%d solo=%d)",
					syncsDelta, totalCommits, soloDelta)
			}
		})
	}
}

func TestTxnGroupCommit_PanicAndGoexitUnlocksCommitMu(t *testing.T) {
	for _, outcome := range []string{"panic", "goexit"} {
		t.Run(outcome, func(t *testing.T) {
			_, mgr, _ := openTxnGroupCommitTestDB(t, "gc_unwind_rows")
			ctx := context.Background()

			failure := errors.New("injected txn durable sync panic")
			var entered atomic.Bool
			undo := durabilitycut.Install(func(e durabilitycut.Event) error {
				if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
					entered.Store(true)
					if outcome == "goexit" {
						runtime.Goexit()
					}
					panic(failure)
				}
				return nil
			})
			var restoreOnce sync.Once
			restore := func() { restoreOnce.Do(undo) }
			t.Cleanup(restore)

			type unwindResult struct {
				recovered any
				returned  bool
			}
			done := make(chan unwindResult, 1)
			go func() {
				var res unwindResult
				defer func() {
					res.recovered = recover()
					done <- res
				}()
				tx, err := mgr.BeginTransaction()
				if err != nil {
					res.recovered = err
					return
				}
				defer func() { _ = tx.Abort() }()
				if _, err := tx.Insert("gc_unwind_rows", []byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
					res.recovered = err
					return
				}
				_ = tx.Commit(ctx)
				res.returned = true
			}()

			select {
			case res := <-done:
				wantRecovery := any(failure)
				if outcome == "goexit" {
					wantRecovery = nil
				}
				if !entered.Load() || res.returned || res.recovered != wantRecovery {
					t.Fatalf("sync %s did not unwind Commit: %+v entered=%t", outcome, res, entered.Load())
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Commit %s did not unwind within 5s", outcome)
			}
			restore()

			if !mgr.txnCommitMu.TryLock() {
				t.Fatalf("txn %s leaked mgr.txnCommitMu", outcome)
			}
			mgr.txnCommitMu.Unlock()
		})
	}
}

func TestTxnGroupCommit_PostInstallErrorAdvancesTxnSeqAndReleasesRowLocks(t *testing.T) {
	_, mgr, _ := openTxnGroupCommitTestDB(t, "gc_post_install_rows")
	ctx := context.Background()

	// Seed document k1 so we can verify rowLocks and conflict tracking after failure.
	seedTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("seed BeginTransaction: %v", err)
	}
	if _, err := seedTx.Insert("gc_post_install_rows", []byte("k1"), []byte(`{"_id":"k1","v":0}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}
	if err := seedTx.Commit(ctx); err != nil {
		t.Fatalf("seed Commit: %v", err)
	}

	// Open a competing snapshot txn BEFORE the failing durable commit.
	competingTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("competing BeginTransaction: %v", err)
	}
	defer func() { _ = competingTx.Abort() }()
	if _, err := competingTx.Get("gc_post_install_rows", []byte("k1")); err != nil {
		t.Fatalf("competing Get: %v", err)
	}

	seqBefore := mgr.txnSeq.Load()
	injected := errors.New("injected post-install command wal fsync failure")
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
			return injected
		}
		return nil
	})
	var restoreOnce sync.Once
	restore := func() { restoreOnce.Do(undo) }
	defer restore()

	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Replace("gc_post_install_rows", []byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
		t.Fatalf("Replace: %v", err)
	}
	commitErr := tx.Commit(ctx)
	if commitErr == nil {
		t.Fatalf("expected error from injected post-install CommandWAL fsync failure, got nil")
	}
	if !errors.Is(commitErr, ErrCommitAmbiguous) && !errors.Is(commitErr, injected) {
		t.Fatalf("unexpected commit error: %v", commitErr)
	}
	restore()

	seqAfter := mgr.txnSeq.Load()
	if seqAfter <= seqBefore {
		t.Fatalf("expected txnSeq to stay advanced after post-install error: before=%d after=%d", seqBefore, seqAfter)
	}
	if !mgr.txnCommitMu.TryLock() {
		t.Fatalf("mgr.txnCommitMu stayed locked after post-install error")
	}
	mgr.txnCommitMu.Unlock()

	// Row locks from the failed post-install txn must have been released cleanly.
	if v, ok := txnManagerRowLocks.Load(mgr); ok {
		tbl := v.(*txnRowLockTable)
		tbl.mu.Lock()
		nLocks := len(tbl.locks)
		tbl.mu.Unlock()
		if nLocks != 0 {
			t.Fatalf("expected 0 retained rowLocks after post-install error, got %d", nLocks)
		}
	}

	// Competing snapshot txn touching k1 must observe ErrTxnConflict because
	// recordCommittedKeysLocked stayed recorded.
	if _, err := competingTx.Replace("gc_post_install_rows", []byte("k1"), []byte(`{"_id":"k1","v":2}`)); err != nil {
		t.Fatalf("competing Replace: %v", err)
	}
	if err := competingTx.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("competing Commit = %v, want ErrTxnConflict", err)
	}

	// A fresh txn must be able to acquire the row lock on k1 via Replace.
	// Commit may return ErrRecoveryRequired after the injected post-append
	// CommandWAL fsync failure, which is expected for this fault injection.
	freshTx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("fresh BeginTransaction: %v", err)
	}
	if _, err := freshTx.Replace("gc_post_install_rows", []byte("k1"), []byte(`{"_id":"k1","v":3}`)); err != nil {
		_ = freshTx.Abort()
		t.Fatalf("fresh Replace (rowLock leaked?): %v", err)
	}
	if err := freshTx.Commit(ctx); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
		t.Fatalf("fresh Commit: %v", err)
	}
}

func BenchmarkTxnGroupCommitConcurrent(b *testing.B) {
	pubDB, mgr, _ := openTxnGroupCommitTestDB(b, "gc_bench_rows")
	ctx := context.Background()
	const workers = 16

	before := pubDB.Stats()
	var seq atomic.Int64
	var latMu sync.Mutex
	latencies := make([]time.Duration, 0, b.N)

	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	perWorker := b.N / workers
	extra := b.N % workers
	for w := 0; w < workers; w++ {
		iters := perWorker
		if w < extra {
			iters++
		}
		if iters == 0 {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, iters)
			for i := 0; i < iters; i++ {
				n := seq.Add(1)
				id := []byte(fmt.Sprintf("k-%d", n))
				doc := []byte(fmt.Sprintf(`{"_id":%q,"n":%d}`, string(id), n))
				start := time.Now()
				tx, err := mgr.BeginTransaction()
				if err != nil {
					b.Errorf("begin: %v", err)
					return
				}
				if _, err := tx.Insert("gc_bench_rows", id, doc); err != nil {
					_ = tx.Abort()
					b.Errorf("insert: %v", err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					b.Errorf("commit: %v", err)
					return
				}
				local = append(local, time.Since(start))
			}
			latMu.Lock()
			latencies = append(latencies, local...)
			latMu.Unlock()
		}()
	}
	wg.Wait()
	b.StopTimer()

	after := pubDB.Stats()
	syncsDelta := txnGroupCommitStatUint64(b, after, "treedb.command_wal.group_commit.syncs_total") -
		txnGroupCommitStatUint64(b, before, "treedb.command_wal.group_commit.syncs_total")
	groupsDelta := txnGroupCommitStatUint64(b, after, "treedb.command_wal.group_commit.groups_total") -
		txnGroupCommitStatUint64(b, before, "treedb.command_wal.group_commit.groups_total")
	soloDelta := txnGroupCommitStatUint64(b, after, "treedb.command_wal.group_commit.bypass.reason.solo_durable_sync_total") -
		txnGroupCommitStatUint64(b, before, "treedb.command_wal.group_commit.bypass.reason.solo_durable_sync_total")

	var p50, p99 time.Duration
	if len(latencies) > 0 {
		slices.Sort(latencies)
		p50 = latencies[len(latencies)/2]
		p99Idx := (len(latencies) * 99) / 100
		if p99Idx >= len(latencies) {
			p99Idx = len(latencies) - 1
		}
		p99 = latencies[p99Idx]
	}
	if b.N > 0 {
		b.ReportMetric(float64(syncsDelta)/float64(b.N), "syncs/commit")
		b.ReportMetric(float64(groupsDelta), "groups")
		b.ReportMetric(float64(soloDelta), "solo_syncs")
		b.ReportMetric(float64(p50.Microseconds())/1000.0, "p50_ms")
		b.ReportMetric(float64(p99.Microseconds())/1000.0, "p99_ms")
	}
}
