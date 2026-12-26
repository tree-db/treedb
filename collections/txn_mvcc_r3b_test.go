package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func openTxnR3BTestDB(tb testing.TB, profile treedb.Profile, colName string) (*treedb.DB, *CollectionManager) {
	tb.Helper()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(profile, tb.TempDir()))
	if err != nil {
		tb.Fatalf("open semantic db (%s): %v", profile, err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	tb.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			tb.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		tb.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	tb.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			tb.Errorf("close manager: %v", err)
		}
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: colName}); err != nil {
		tb.Fatalf("create collection %q: %v", colName, err)
	}
	if _, err := mgr.OpenCollection(colName); err != nil {
		tb.Fatalf("open collection %q: %v", colName, err)
	}
	return pubDB, mgr
}

func TestTxnMVCCConcurrentDisjointAndConflictingCommits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr := openTxnR3BTestDB(t, tc.profile, "r3b_rows")
			ctx := context.Background()

			// 1. Disjoint concurrent commits must not block each other or lose updates.
			const workers = 16
			const perWorker = 40
			var wg sync.WaitGroup
			errCh := make(chan error, workers*perWorker)
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func(worker int) {
					defer wg.Done()
					for i := 0; i < perWorker; i++ {
						id := []byte(fmt.Sprintf("w%02d-k%04d", worker, i))
						doc := []byte(fmt.Sprintf(`{"_id":"w%02d-k%04d","w":%d,"i":%d}`, worker, i, worker, i))
						tx, err := mgr.BeginTransaction()
						if err != nil {
							errCh <- fmt.Errorf("begin: %w", err)
							return
						}
						if _, err := tx.Insert("r3b_rows", id, doc); err != nil {
							_ = tx.Abort()
							errCh <- fmt.Errorf("insert: %w", err)
							return
						}
						if err := tx.Commit(ctx); err != nil {
							if errors.Is(err, ErrTxnConflict) {
								// Retry on benign root-publication conflict.
								i--
								continue
							}
							errCh <- fmt.Errorf("commit: %w", err)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("disjoint commit failed: %v", err)
			}

			// Verify all rows persisted.
			verifyTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
			if err != nil {
				t.Fatalf("verify begin: %v", err)
			}
			for w := 0; w < workers; w++ {
				for i := 0; i < perWorker; i++ {
					id := []byte(fmt.Sprintf("w%02d-k%04d", w, i))
					got, err := verifyTx.Get("r3b_rows", id)
					if err != nil || got == nil {
						_ = verifyTx.Abort()
						t.Fatalf("missing key %s: got=%q err=%v", id, got, err)
					}
				}
			}
			if err := verifyTx.Abort(); err != nil {
				t.Fatalf("verify abort: %v", err)
			}

			// 2. ABA detection: T2 must detect T1 (v0->v1) + T3 (v1->v0) even if T1 is paused before finalizing.
			seedTx, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("seed begin: %v", err)
			}
			if _, err := seedTx.Insert("r3b_rows", []byte("aba"), []byte(`{"_id":"aba","v":0}`)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}
			if err := seedTx.Commit(ctx); err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			t2, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("t2 begin: %v", err)
			}
			defer func() { _ = t2.Abort() }()
			if _, err := t2.Get("r3b_rows", []byte("aba")); err != nil {
				t.Fatalf("t2 get: %v", err)
			}
			if _, err := t2.Replace("r3b_rows", []byte("aba"), []byte(`{"_id":"aba","v":99}`)); err != nil {
				t.Fatalf("t2 replace: %v", err)
			}

			t1, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("t1 begin: %v", err)
			}
			if _, err := t1.Replace("r3b_rows", []byte("aba"), []byte(`{"_id":"aba","v":1}`)); err != nil {
				t.Fatalf("t1 replace: %v", err)
			}
			if err := t1.Commit(ctx); err != nil {
				t.Fatalf("t1 commit: %v", err)
			}

			t3, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("t3 begin: %v", err)
			}
			if _, err := t3.Replace("r3b_rows", []byte("aba"), []byte(`{"_id":"aba","v":0}`)); err != nil {
				t.Fatalf("t3 replace: %v", err)
			}
			if err := t3.Commit(ctx); err != nil {
				t.Fatalf("t3 commit: %v", err)
			}

			if err := t2.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("t2 expected ErrTxnConflict on ABA, got %v", err)
			}

			// 3. Disjoint txn commits do NOT block behind a paused writer on another key.
			pausedWriter, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("pausedWriter begin: %v", err)
			}
			if _, err := pausedWriter.Insert("r3b_rows", []byte("paused-key"), []byte(`{"_id":"paused-key","v":1}`)); err != nil {
				t.Fatalf("pausedWriter insert: %v", err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			pausedWriter.setBeforeNativeCommit(func() {
				close(entered)
				<-release
			})
			pausedDone := make(chan error, 1)
			go func() {
				pausedDone <- pausedWriter.Commit(ctx)
			}()
			<-entered

			disjointDone := make(chan error, 1)
			go func() {
				tx, bErr := mgr.BeginTransaction()
				if bErr != nil {
					disjointDone <- bErr
					return
				}
				if _, iErr := tx.Insert("r3b_rows", []byte("other-key"), []byte(`{"_id":"other-key","v":1}`)); iErr != nil {
					_ = tx.Abort()
					disjointDone <- iErr
					return
				}
				disjointDone <- tx.Commit(ctx)
			}()

			select {
			case err := <-disjointDone:
				if err != nil {
					close(release)
					<-pausedDone
					t.Fatalf("disjoint commit failed while paused-key in flight: %v", err)
				}
			case <-time.After(2 * time.Second):
				close(release)
				<-pausedDone
				t.Fatalf("disjoint commit blocked behind paused-key in flight")
			}

			// Same-key writer must conflict while paused-key is still in flight.
			sameKeyTx, err := mgr.BeginTransaction()
			if err != nil {
				close(release)
				<-pausedDone
				t.Fatalf("sameKeyTx begin: %v", err)
			}
			if _, err := sameKeyTx.Insert("r3b_rows", []byte("paused-key"), []byte(`{"_id":"paused-key","v":2}`)); err != nil {
				close(release)
				<-pausedDone
				t.Fatalf("sameKeyTx insert: %v", err)
			}
			sameKeyErr := sameKeyTx.Commit(ctx)
			if !errors.Is(sameKeyErr, ErrTxnConflict) {
				close(release)
				<-pausedDone
				t.Fatalf("sameKeyTx expected ErrTxnConflict while paused-key in flight, got %v", sameKeyErr)
			}

			close(release)
			if err := <-pausedDone; err != nil {
				t.Fatalf("pausedWriter commit failed: %v", err)
			}
		})
	}
}

func TestTxnMVCCReadCommittedRefreshWaitsForInFlightAfterPriorConflict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr := openTxnR3BTestDB(t, tc.profile, "r3b_rc")
			ctx := context.Background()

			seed, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("seed begin: %v", err)
			}
			if _, err := seed.Insert("r3b_rc", []byte("rc-key"), []byte(`{"_id":"rc-key","v":0}`)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}
			if err := seed.Commit(ctx); err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			reader, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("reader begin: %v", err)
			}
			defer func() { _ = reader.Abort() }()
			if _, err := reader.Get("r3b_rc", []byte("rc-key")); err != nil {
				t.Fatalf("reader get: %v", err)
			}

			// First writer completes, making reader's baseline stale (conflict == true).
			w1, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("w1 begin: %v", err)
			}
			if _, err := w1.Replace("r3b_rc", []byte("rc-key"), []byte(`{"_id":"rc-key","v":1}`)); err != nil {
				t.Fatalf("w1 replace: %v", err)
			}
			if err := w1.Commit(ctx); err != nil {
				t.Fatalf("w1 commit: %v", err)
			}

			// Second writer on the same key pauses in flight.
			w2, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("w2 begin: %v", err)
			}
			if _, err := w2.Replace("r3b_rc", []byte("rc-key"), []byte(`{"_id":"rc-key","v":2}`)); err != nil {
				t.Fatalf("w2 replace: %v", err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			w2.setBeforeNativeCommit(func() {
				close(entered)
				<-release
			})
			w2Done := make(chan error, 1)
			go func() {
				w2Done <- w2.Commit(ctx)
			}()
			<-entered

			type lockResult struct {
				acquired  bool
				doc       []byte
				exists    bool
				refreshed bool
				err       error
			}
			lockDone := make(chan lockResult, 1)
			go func() {
				acq, doc, exists, refreshed, lErr := reader.LockKeyForReadCommittedRefresh(ctx, "r3b_rc", []byte("rc-key"), RowLockModeUpdate, false, false)
				lockDone <- lockResult{acquired: acq, doc: doc, exists: exists, refreshed: refreshed, err: lErr}
			}()

			select {
			case res := <-lockDone:
				close(release)
				<-w2Done
				t.Fatalf("LockKeyForReadCommittedRefresh returned early before in-flight w2 finished: %+v doc=%q", res, res.doc)
			case <-time.After(50 * time.Millisecond):
			}

			close(release)
			if err := <-w2Done; err != nil {
				t.Fatalf("w2 commit: %v", err)
			}

			res := <-lockDone
			if res.err != nil || !res.acquired || !res.exists || !res.refreshed {
				t.Fatalf("RC refresh lock = %+v, want acquired=true exists=true refreshed=true err=nil", res)
			}
			if string(res.doc) != `{"_id":"rc-key","v":2}` {
				t.Fatalf("RC refreshed doc = %q, want v:2", string(res.doc))
			}
		})
	}
}

func TestTxnMVCCReadSetABABetweenUnlockAndNativeBegin(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr := openTxnR3BTestDB(t, tc.profile, "r3b_aba")
			ctx := context.Background()

			seed, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("seed begin: %v", err)
			}
			if _, err := seed.Insert("r3b_aba", []byte("x"), []byte(`{"_id":"x","v":0}`)); err != nil {
				t.Fatalf("seed insert x: %v", err)
			}
			if _, err := seed.Insert("r3b_aba", []byte("y"), []byte(`{"_id":"y","v":0}`)); err != nil {
				t.Fatalf("seed insert y: %v", err)
			}
			if err := seed.Commit(ctx); err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			// txA reads X and writes Y with TrackReadSet enabled.
			txA, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
			if err != nil {
				t.Fatalf("txA begin: %v", err)
			}
			defer func() { _ = txA.Abort() }()
			if _, err := txA.Get("r3b_aba", []byte("x")); err != nil {
				t.Fatalf("txA get x: %v", err)
			}
			if _, err := txA.Replace("r3b_aba", []byte("y"), []byte(`{"_id":"y","v":1}`)); err != nil {
				t.Fatalf("txA replace y: %v", err)
			}

			entered := make(chan struct{})
			release := make(chan struct{})
			txA.setBeforeNativeBegin(func() {
				close(entered)
				<-release
			})
			aDone := make(chan error, 1)
			go func() {
				aDone <- txA.Commit(ctx)
			}()
			<-entered

			// While txA has released txnCommitMu but has not yet called nativeJSON.Begin,
			// perform an ABA update on X: v:0 -> v:1 -> v:0.
			txB, err := mgr.BeginTransaction()
			if err != nil {
				close(release)
				<-aDone
				t.Fatalf("txB begin: %v", err)
			}
			if _, err := txB.Replace("r3b_aba", []byte("x"), []byte(`{"_id":"x","v":1}`)); err != nil {
				close(release)
				<-aDone
				t.Fatalf("txB replace x: %v", err)
			}
			if err := txB.Commit(ctx); err != nil {
				close(release)
				<-aDone
				t.Fatalf("txB commit: %v", err)
			}

			txC, err := mgr.BeginTransaction()
			if err != nil {
				close(release)
				<-aDone
				t.Fatalf("txC begin: %v", err)
			}
			if _, err := txC.Replace("r3b_aba", []byte("x"), []byte(`{"_id":"x","v":0}`)); err != nil {
				close(release)
				<-aDone
				t.Fatalf("txC replace x: %v", err)
			}
			if err := txC.Commit(ctx); err != nil {
				close(release)
				<-aDone
				t.Fatalf("txC commit: %v", err)
			}

			close(release)
			if err := <-aDone; !errors.Is(err, ErrTxnConflict) {
				t.Fatalf("txA expected ErrTxnConflict on read-set ABA before native Begin, got %v", err)
			}
		})
	}
}

func TestTxnMVCCSerializableScanAndWriteSameCollection(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr := openTxnR3BTestDB(t, tc.profile, "r3b_ser")
			ctx := context.Background()

			seed, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("seed begin: %v", err)
			}
			if _, err := seed.Insert("r3b_ser", []byte("k1"), []byte(`{"_id":"k1","v":1}`)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}
			if err := seed.Commit(ctx); err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			defer func() { _ = tx.Abort() }()
			if _, err := tx.Scan("r3b_ser", 10, func(DocumentRecord) (bool, error) {
				return true, nil
			}); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if _, err := tx.Insert("r3b_ser", []byte("k2"), []byte(`{"_id":"k2","v":2}`)); err != nil {
				t.Fatalf("insert: %v", err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("serializable scan+write commit failed with no competing writer: %v", err)
			}
		})
	}
}

func TestTxnMVCCLockKeyNoWaitAndSkipLockedOnInFlightWrite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr := openTxnR3BTestDB(t, tc.profile, "r3b_nowait")
			ctx := context.Background()

			seed, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("seed begin: %v", err)
			}
			if _, err := seed.Insert("r3b_nowait", []byte("r1"), []byte(`{"_id":"r1","v":0}`)); err != nil {
				t.Fatalf("seed insert: %v", err)
			}
			if err := seed.Commit(ctx); err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			writer, err := mgr.BeginTransaction()
			if err != nil {
				t.Fatalf("writer begin: %v", err)
			}
			if _, err := writer.Replace("r3b_nowait", []byte("r1"), []byte(`{"_id":"r1","v":1}`)); err != nil {
				t.Fatalf("writer replace: %v", err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			writer.setBeforeNativeCommit(func() {
				close(entered)
				<-release
			})
			wDone := make(chan error, 1)
			go func() {
				wDone <- writer.Commit(ctx)
			}()
			<-entered

			reader, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				close(release)
				<-wDone
				t.Fatalf("reader begin: %v", err)
			}
			defer func() { _ = reader.Abort() }()

			if acq, err := reader.LockKey(ctx, "r3b_nowait", []byte("r1"), RowLockModeUpdate, true, false); acq || !errors.Is(err, ErrLockNotAvailable) {
				close(release)
				<-wDone
				t.Fatalf("LockKey NOWAIT = (%v, %v), want (false, ErrLockNotAvailable)", acq, err)
			}
			if acq, err := reader.LockKey(ctx, "r3b_nowait", []byte("r1"), RowLockModeUpdate, false, true); acq || err != nil {
				close(release)
				<-wDone
				t.Fatalf("LockKey SKIP LOCKED = (%v, %v), want (false, nil)", acq, err)
			}
			if acq, _, _, _, err := reader.LockKeyForReadCommittedRefresh(ctx, "r3b_nowait", []byte("r1"), RowLockModeUpdate, true, false); acq || !errors.Is(err, ErrLockNotAvailable) {
				close(release)
				<-wDone
				t.Fatalf("LockKeyForReadCommittedRefresh NOWAIT = (%v, %v), want (false, ErrLockNotAvailable)", acq, err)
			}
			if acq, _, _, _, err := reader.LockKeyForReadCommittedRefresh(ctx, "r3b_nowait", []byte("r1"), RowLockModeUpdate, false, true); acq || err != nil {
				close(release)
				<-wDone
				t.Fatalf("LockKeyForReadCommittedRefresh SKIP LOCKED = (%v, %v), want (false, nil)", acq, err)
			}

			close(release)
			if err := <-wDone; err != nil {
				t.Fatalf("writer commit: %v", err)
			}
		})
	}
}

func BenchmarkTxnMVCCConcurrentDisjointCommit(b *testing.B) {
	for _, tc := range []struct {
		name    string
		profile treedb.Profile
	}{
		{name: "fast", profile: treedb.ProfileFast},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed},
	} {
		b.Run(tc.name, func(b *testing.B) {
			_, mgr := openTxnR3BTestDB(b, tc.profile, "r3b_bench")
			ctx := context.Background()
			const concurrency = 64
			const keysPerWorker = 16

			// Seed disjoint keys.
			seedTx, err := mgr.BeginTransaction()
			if err != nil {
				b.Fatalf("seed begin: %v", err)
			}
			for w := 0; w < concurrency; w++ {
				for k := 0; k < keysPerWorker; k++ {
					id := fmt.Sprintf("w%02d-k%02d", w, k)
					doc := []byte(fmt.Sprintf(`{"_id":"%s","v":0}`, id))
					if _, err := seedTx.Insert("r3b_bench", []byte(id), doc); err != nil {
						b.Fatalf("seed insert: %v", err)
					}
				}
			}
			if err := seedTx.Commit(ctx); err != nil {
				b.Fatalf("seed commit: %v", err)
			}

			var workerSeq atomic.Int64
			var conflicts atomic.Int64
			var commits atomic.Int64

			b.ResetTimer()
			var wg sync.WaitGroup
			wg.Add(concurrency)
			perWorker := b.N / concurrency
			if perWorker < 1 {
				perWorker = 1
			}
			for w := 0; w < concurrency; w++ {
				go func() {
					defer wg.Done()
					idBase := int(workerSeq.Add(1)-1) % concurrency
					for i := 0; i < perWorker; i++ {
						id := []byte(fmt.Sprintf("w%02d-k%02d", idBase, i%keysPerWorker))
						doc := []byte(fmt.Sprintf(`{"_id":"w%02d-k%02d","v":%d}`, idBase, i%keysPerWorker, i+1))
						tx, err := mgr.BeginTransaction()
						if err != nil {
							b.Errorf("begin: %v", err)
							return
						}
						if _, err := tx.Replace("r3b_bench", id, doc); err != nil {
							_ = tx.Abort()
							b.Errorf("replace: %v", err)
							return
						}
						if err := tx.Commit(ctx); err != nil {
							if errors.Is(err, ErrTxnConflict) {
								conflicts.Add(1)
								continue
							}
							b.Errorf("commit: %v", err)
							return
						}
						commits.Add(1)
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			b.ReportMetric(float64(conflicts.Load()), "conflicts")
			b.ReportMetric(float64(commits.Load()), "commits")
		})
	}
}
