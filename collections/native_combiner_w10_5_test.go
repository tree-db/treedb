package collections

import (
	"context"
	"encoding/json"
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

func w10_5_StatU64(stats map[string]string, key string) uint64 {
	v, _ := strconv.ParseUint(stats[key], 10, 64)
	return v
}

func w10_5_CopyDirForCrash(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		if info.Name() == "LOCK" {
			return nil
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode())
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(out, in)
		closeErr := out.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		t.Fatalf("copy crash dir %s -> %s: %v", src, dst, err)
	}
}

func w10_5_OpenProfileManager(t testing.TB, dir string, profile treedb.Profile) (*treedb.DB, *CollectionManager) {
	t.Helper()
	opts := treedb.OptionsForSemantic(profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%v): %v", profile, err)
	}
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		_ = db.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	return db, mgr
}

func w10_5_SeedDoc(t testing.TB, mgr *CollectionManager, col, id string, doc []byte) {
	t.Helper()
	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("seed BeginTransaction: %v", err)
	}
	if _, err := tx.Insert(col, []byte(id), doc); err != nil {
		_ = tx.Abort()
		t.Fatalf("seed Insert(%s, %s): %v", col, id, err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("seed Commit(%s, %s): %v", col, id, err)
	}
}

func TestW10_5_NativeFlatCombinerDurableAndRelaxedCorrectnessAndWALReplay(t *testing.T) {
	for _, tc := range []struct {
		name      string
		profile   treedb.Profile
		crashCopy bool
	}{
		{name: "durable", profile: treedb.ProfileCommandWALDurable, crashCopy: true},
		{name: "relaxed", profile: treedb.ProfileCommandWALRelaxed, crashCopy: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			db, mgr := w10_5_OpenProfileManager(t, dir, tc.profile)

			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w10_5_orders"}); err != nil {
				t.Fatalf("CreateCollection 1: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w10_5_audit"}); err != nil {
				t.Fatalf("CreateCollection 2: %v", err)
			}
			// Seed one doc in each collection so native semantic roots are warm.
			w10_5_SeedDoc(t, mgr, "w10_5_orders", "seed", []byte(`{"v":0}`))
			w10_5_SeedDoc(t, mgr, "w10_5_audit", "seed", []byte(`{"ref":0}`))

			const (
				workers = 32
				iters   = 15
			)
			var (
				wg    sync.WaitGroup
				errCh = make(chan error, workers)
			)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for iter := 0; iter < iters; iter++ {
						tx, err := mgr.BeginTransaction()
						if err != nil {
							errCh <- fmt.Errorf("begin w=%d i=%d: %w", id, iter, err)
							return
						}
						docID := []byte(fmt.Sprintf("w%02d-i%04d", id, iter))
						val := id*10000 + iter
						doc1 := []byte(fmt.Sprintf(`{"w":%d,"i":%d,"v":%d}`, id, iter, val))
						doc2 := []byte(fmt.Sprintf(`{"ref":%d}`, val))
						if _, err := tx.Insert("w10_5_orders", docID, doc1); err != nil {
							_ = tx.Abort()
							errCh <- fmt.Errorf("insert c1 %s: %w", docID, err)
							return
						}
						if _, err := tx.Insert("w10_5_audit", docID, doc2); err != nil {
							_ = tx.Abort()
							errCh <- fmt.Errorf("insert c2 %s: %w", docID, err)
							return
						}
						if err := tx.Commit(ctx); err != nil {
							errCh <- fmt.Errorf("commit %s: %w", docID, err)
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

			stats := db.Stats()
			groups := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_groups")
			coalesced := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_coalesced_commits")
			t.Logf("%s multi-collection stats: groups=%d coalesced=%d fallbacks=%s",
				tc.name, groups, coalesced, stats["treedb.cache.cow.native_combiner_fallbacks"])
			if groups == 0 || coalesced < 2 {
				t.Fatalf("%s: expected native flat combiner activation, got groups=%d coalesced=%d", tc.name, groups, coalesced)
			}

			verifyDocs := func(label string, m *CollectionManager) {
				t.Helper()
				rtx, err := m.BeginTransaction(TransactionOptions{ReadOnly: true})
				if err != nil {
					t.Fatalf("%s begin read tx: %v", label, err)
				}
				defer func() { _ = rtx.Abort() }()
				for w := 0; w < workers; w++ {
					for iter := 0; iter < iters; iter++ {
						docID := fmt.Sprintf("w%02d-i%04d", w, iter)
						want := w*10000 + iter
						raw1, err := rtx.Get("w10_5_orders", []byte(docID))
						if err != nil {
							t.Fatalf("%s c1 missing %s: %v", label, docID, err)
						}
						var d1 map[string]any
						if err := json.Unmarshal(raw1, &d1); err != nil {
							t.Fatalf("%s unmarshal c1 %s: %v", label, docID, err)
						}
						if int(d1["v"].(float64)) != want {
							t.Fatalf("%s c1 %s v=%v want %d", label, docID, d1["v"], want)
						}
						raw2, err := rtx.Get("w10_5_audit", []byte(docID))
						if err != nil {
							t.Fatalf("%s c2 missing %s: %v", label, docID, err)
						}
						var d2 map[string]any
						if err := json.Unmarshal(raw2, &d2); err != nil {
							t.Fatalf("%s unmarshal c2 %s: %v", label, docID, err)
						}
						if int(d2["ref"].(float64)) != want {
							t.Fatalf("%s c2 %s ref=%v want %d", label, docID, d2["ref"], want)
						}
					}
				}
			}
			verifyDocs("live", mgr)

			// Simulate sudden crash BEFORE Close() (unflushed COW cut + on-disk CommandWAL).
			var crashDir string
			if tc.crashCopy {
				crashDir = filepath.Join(t.TempDir(), "crash_replay")
				w10_5_CopyDirForCrash(t, dir, crashDir)
			}

			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}

			// Clean reopen check.
			db2, mgr2 := w10_5_OpenProfileManager(t, dir, tc.profile)
			verifyDocs("clean_reopen", mgr2)
			if err := mgr2.Close(); err != nil {
				t.Fatalf("mgr2.Close: %v", err)
			}
			if err := db2.Close(); err != nil {
				t.Fatalf("db2.Close: %v", err)
			}

			// Crash-recovery CommandWAL replay check (durable profile).
			if tc.crashCopy {
				dbCrash, mgrCrash := w10_5_OpenProfileManager(t, crashDir, tc.profile)
				verifyDocs("crash_wal_replay", mgrCrash)
				if err := mgrCrash.Close(); err != nil {
					t.Fatalf("mgrCrash.Close: %v", err)
				}
				if err := dbCrash.Close(); err != nil {
					t.Fatalf("dbCrash.Close: %v", err)
				}
			}
		})
	}
}

func TestW10_5_NativeFlatCombinerDisjointnessNonPointAndMVCCFenceRace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, mgr := w10_5_OpenProfileManager(t, dir, treedb.ProfileCommandWALDurable)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w10_5_race"}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	for i := 0; i < 4; i++ {
		w10_5_SeedDoc(t, mgr, "w10_5_race", fmt.Sprintf("hot-%d", i), []byte(`{"cnt":0}`))
	}

	const (
		disjointWorkers = 16
		disjointIters   = 15
		hotWorkers      = 8
		hotIters        = 12
		serialWorkers   = 4
		readerWorkers   = 4
	)
	var (
		wg        sync.WaitGroup
		auxWG     sync.WaitGroup
		stopAux   atomic.Bool
		hotCommit [4]atomic.Int64
		errCh     = make(chan error, 64)
		doneCh    = make(chan struct{})
	)

	// 1) Concurrent BeginTransaction readers asserting monotonic startSeq vs visibility.
	for r := 0; r < readerWorkers; r++ {
		auxWG.Add(1)
		go func() {
			defer auxWG.Done()
			var prevSeq uint64
			for !stopAux.Load() {
				tx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
				if err != nil {
					errCh <- err
					return
				}
				if tx.startSeq < prevSeq {
					_ = tx.Abort()
					errCh <- fmt.Errorf("non-monotonic BeginTransaction startSeq: %d < %d", tx.startSeq, prevSeq)
					return
				}
				prevSeq = tx.startSeq
				_, _ = tx.Get("w10_5_race", []byte("hot-0"))
				_ = tx.Abort()
			}
		}()
	}

	// 2) Concurrent Serializable scan transactions (non-point range/collection deps).
	for s := 0; s < serialWorkers; s++ {
		auxWG.Add(1)
		go func(id int) {
			defer auxWG.Done()
			for iter := 0; !stopAux.Load(); iter++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
				if err != nil {
					errCh <- err
					return
				}
				seen := 0
				_, err = tx.Scan("w10_5_race", 64, func(DocumentRecord) (bool, error) {
					seen++
					return true, nil
				})
				if err != nil {
					_ = tx.Abort()
					errCh <- err
					return
				}
				docID := []byte(fmt.Sprintf("ser-%d-%d", id, iter))
				if _, err := tx.Insert("w10_5_race", docID, []byte(fmt.Sprintf(`{"seen":%d}`, seen))); err != nil {
					_ = tx.Abort()
					continue
				}
				if err := tx.Commit(ctx); err != nil && !errors.Is(err, ErrTxnConflict) {
					errCh <- fmt.Errorf("serializable commit unexpected err: %w", err)
					return
				}
			}
		}(s)
	}

	// 3) Concurrent Checkpoint + raw WriteSync racing against native combiner waves.
	auxWG.Add(2)
	go func() {
		defer auxWG.Done()
		for !stopAux.Load() {
			if err := db.Checkpoint(); err != nil {
				errCh <- err
				return
			}
			time.Sleep(4 * time.Millisecond)
		}
	}()
	go func() {
		defer auxWG.Done()
		for i := 0; !stopAux.Load(); i++ {
			bt := db.NewBatch()
			_ = bt.Set([]byte(fmt.Sprintf("w10_5_raw_sync_%d", i)), []byte("v"))
			err := bt.WriteSync()
			_ = bt.Close()
			if err != nil {
				errCh <- err
				return
			}
		}
	}()

	// 4) Overlapping hot-key RMW transactions (must serialize cleanly without lost updates).
	for h := 0; h < hotWorkers; h++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			keyIdx := id % 4
			hotKey := []byte(fmt.Sprintf("hot-%d", keyIdx))
			for iter := 0; iter < hotIters; iter++ {
				for attempt := 0; attempt < 60; attempt++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
					if err != nil {
						errCh <- err
						return
					}
					raw, err := tx.Get("w10_5_race", hotKey)
					if err != nil {
						_ = tx.Abort()
						errCh <- err
						return
					}
					var doc map[string]any
					if err := json.Unmarshal(raw, &doc); err != nil {
						_ = tx.Abort()
						errCh <- err
						return
					}
					nextCnt := int(doc["cnt"].(float64)) + 1
					if _, err := tx.Replace("w10_5_race", hotKey, []byte(fmt.Sprintf(`{"cnt":%d}`, nextCnt))); err != nil {
						_ = tx.Abort()
						errCh <- err
						return
					}
					err = tx.Commit(ctx)
					if err == nil {
						hotCommit[keyIdx].Add(1)
						break
					}
					if !errors.Is(err, ErrTxnConflict) {
						errCh <- fmt.Errorf("hot commit %s unexpected err: %w", hotKey, err)
						return
					}
				}
			}
		}(h)
	}

	// 5) Disjoint primary-only transactions (coalescing into waves).
	for d := 0; d < disjointWorkers; d++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < disjointIters; iter++ {
				tx, err := mgr.BeginTransaction()
				if err != nil {
					errCh <- err
					return
				}
				docID := []byte(fmt.Sprintf("disj-%02d-%04d", id, iter))
				if _, err := tx.Insert("w10_5_race", docID, []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, id, iter))); err != nil {
					_ = tx.Abort()
					errCh <- err
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- fmt.Errorf("disjoint commit %s: %w", docID, err)
					return
				}
			}
		}(d)
	}

	go func() {
		wg.Wait()
		stopAux.Store(true)
		auxWG.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-time.After(45 * time.Second):
		t.Fatal("deadlock detected in W10-5 disjoint+overlap+serializable+MVCCFence+Checkpoint+WriteSync stress")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Assert ZERO lost updates on every hot key!
	rtx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("verify BeginTransaction: %v", err)
	}
	defer func() { _ = rtx.Abort() }()
	for i := 0; i < 4; i++ {
		hotKey := []byte(fmt.Sprintf("hot-%d", i))
		raw, err := rtx.Get("w10_5_race", hotKey)
		if err != nil {
			t.Fatalf("Get(%s): %v", hotKey, err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal %s: %v", hotKey, err)
		}
		got := int64(doc["cnt"].(float64))
		want := hotCommit[i].Load()
		if got != want {
			t.Fatalf("lost update on %s: got cnt=%d want=%d", hotKey, got, want)
		}
	}

	stats := db.Stats()
	groups := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_groups")
	coalesced := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_coalesced_commits")
	t.Logf("stress stats: groups=%d coalesced=%d fallbacks=%s",
		groups, coalesced, stats["treedb.cache.cow.native_combiner_fallbacks"])
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected native combiner activation under stress, got groups=%d coalesced=%d", groups, coalesced)
	}
}

func w10_5_BenchNativeCommitParallel(b *testing.B, profile treedb.Profile, concurrency int) {
	ctx := context.Background()
	db, mgr := w10_5_OpenProfileManager(b, b.TempDir(), profile)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bench_orders"}); err != nil {
		b.Fatal(err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bench_audit"}); err != nil {
		b.Fatal(err)
	}
	w10_5_SeedDoc(b, mgr, "bench_orders", "seed", []byte(`{"v":0}`))
	w10_5_SeedDoc(b, mgr, "bench_audit", "seed", []byte(`{"v":0}`))

	var seq atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	if concurrency == 1 {
		for i := 0; i < b.N; i++ {
			id := seq.Add(1)
			key := []byte(fmt.Sprintf("k%010d", id))
			doc := []byte(fmt.Sprintf(`{"v":%d}`, id))
			tx, err := mgr.BeginTransaction()
			if err != nil {
				b.Fatal(err)
			}
			if _, err := tx.Insert("bench_orders", key, doc); err != nil {
				_ = tx.Abort()
				b.Fatal(err)
			}
			if _, err := tx.Insert("bench_audit", key, doc); err != nil {
				_ = tx.Abort()
				b.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				b.Fatal(err)
			}
		}
	} else {
		var wg sync.WaitGroup
		var next atomic.Int64
		var errOnce sync.Once
		var firstErr error
		wg.Add(concurrency)
		for g := 0; g < concurrency; g++ {
			go func() {
				defer wg.Done()
				for {
					idx := int(next.Add(1))
					if idx > b.N {
						return
					}
					key := []byte(fmt.Sprintf("k%010d", idx))
					doc := []byte(fmt.Sprintf(`{"v":%d}`, idx))
					tx, err := mgr.BeginTransaction()
					if err != nil {
						errOnce.Do(func() { firstErr = err })
						return
					}
					if _, err := tx.Insert("bench_orders", key, doc); err != nil {
						_ = tx.Abort()
						errOnce.Do(func() { firstErr = err })
						return
					}
					if _, err := tx.Insert("bench_audit", key, doc); err != nil {
						_ = tx.Abort()
						errOnce.Do(func() { firstErr = err })
						return
					}
					if err := tx.Commit(ctx); err != nil {
						errOnce.Do(func() { firstErr = err })
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			b.Fatal(firstErr)
		}
	}
	b.StopTimer()
	stats := db.Stats()
	groups := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_groups")
	coalesced := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_coalesced_commits")
	if b.N > 0 {
		b.ReportMetric(float64(groups), "native_groups")
		b.ReportMetric(float64(coalesced)/float64(b.N), "coalesced_ratio")
	}
}

func BenchmarkW10_5_NativeDurableCommitParallel64(b *testing.B) {
	w10_5_BenchNativeCommitParallel(b, treedb.ProfileCommandWALDurable, 64)
}

func BenchmarkW10_5_NativeRelaxedCommitParallel64(b *testing.B) {
	w10_5_BenchNativeCommitParallel(b, treedb.ProfileCommandWALRelaxed, 64)
}

func BenchmarkW10_5_NativeCommitSolo1(b *testing.B) {
	b.Run("durable", func(b *testing.B) {
		w10_5_BenchNativeCommitParallel(b, treedb.ProfileCommandWALDurable, 1)
	})
	b.Run("relaxed", func(b *testing.B) {
		w10_5_BenchNativeCommitParallel(b, treedb.ProfileCommandWALRelaxed, 1)
	})
}
