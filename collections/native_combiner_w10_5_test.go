package collections

import (
	"bytes"
	"context"
	"encoding/binary"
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
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func w10_5_FindActiveCommandWALSegment(t *testing.T, dir string) string {
	t.Helper()
	var bestName, bestPath string
	err := filepath.Walk(dir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() || info.Size() == 0 {
			return nil
		}
		name := info.Name()
		if !commitlog.IsCommandSegmentName(name) {
			return nil
		}
		if bestPath == "" || name > bestName {
			bestName = name
			bestPath = path
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s for CommandWAL segment: %v", dir, err)
	}
	if bestPath == "" {
		t.Fatalf("could not locate any non-empty CommandWAL segment in %s", dir)
	}
	return bestPath
}

func w10_5_TearLastFrame(t *testing.T, segPath string) {
	t.Helper()
	image, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	if bytes.HasPrefix(image, []byte("TDBWAL")) {
		extMagic := []byte{'T', 'D', 'B', 'E', 'X', 'T', 3, 0}
		pos := bytes.LastIndex(image, extMagic)
		if pos < 4096 || pos+96 > len(image) {
			t.Fatalf("fixed WAL %s missing extent start witness", filepath.Base(segPath))
		}
		end := int64(binary.LittleEndian.Uint64(image[pos+48 : pos+56]))
		if end <= int64(pos)+96+8+56 || end > int64(len(image)) {
			t.Fatalf("fixed WAL %s invalid extent end=%d for start=%d len=%d", filepath.Base(segPath), end, pos, len(image))
		}
		clear(image[int64(pos)+96+8+56 : end])
		if err := os.WriteFile(segPath, image, 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", segPath, err)
		}
		return
	}
	if len(image) <= 4 {
		t.Fatalf("stream WAL %s too small (%d bytes)", filepath.Base(segPath), len(image))
	}
	if err := os.Truncate(segPath, int64(len(image)-4)); err != nil {
		t.Fatalf("Truncate(%s): %v", segPath, err)
	}
}

func w10_5_AppendTornTail(t *testing.T, segPath string, nextLSN uint64, class commitlog.CommandDurabilityClass) {
	t.Helper()
	payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{{
		Op:    commitlog.RawKVOpSet,
		Key:   []byte("w10_5_uncommitted_torn_tail"),
		Value: []byte("torn-trailing-frame-payload-bytes"),
	}})
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayload: %v", err)
	}
	w, err := commitlog.NewWriterWithOptions(segPath, commitlog.Options{})
	if err != nil {
		t.Fatalf("NewWriterWithOptions(%s): %v", segPath, err)
	}
	if err := w.AppendCommandV2(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		LSN:             nextLSN,
		Kind:            commitlog.CommandKindRawKVBatch,
		Scope:           commitlog.CommandScopeRawKV,
		DurabilityClass: class,
		PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
		Payload:         payload,
	}); err != nil {
		_ = w.Close()
		t.Fatalf("AppendCommandV2(torn tail): %v", err)
	}
	if err := w.Flush(); err != nil {
		_ = w.Close()
		t.Fatalf("Flush(torn tail): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(torn tail): %v", err)
	}
	w10_5_TearLastFrame(t, segPath)
}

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
		switch info.Name() {
		case "LOCK", "INIT.LOCK", "command-wal-journal-owner.lock":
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
			dbOpen := true
			mgrOpen := true
			t.Cleanup(func() {
				if mgrOpen {
					_ = mgr.Close()
				}
				if dbOpen {
					_ = db.Close()
				}
			})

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
			var (
				crashDir           string
				tornDurableDir     string
				truncRelaxedDir    string
				appliedBeforeCrash uint64
				liveMaxBeforeCrash uint64
			)
			if tc.crashCopy {
				appliedBeforeCrash = w10_5_StatU64(stats, "treedb.command_wal.applied_lsn")
				liveMaxBeforeCrash = w10_5_StatU64(stats, "treedb.command_wal.live_max_lsn")
				if liveMaxBeforeCrash <= appliedBeforeCrash {
					t.Fatalf("expected unflushed CommandWAL frames before crash copy: live_max_lsn=%d applied_lsn=%d",
						liveMaxBeforeCrash, appliedBeforeCrash)
				}
				crashDir = filepath.Join(t.TempDir(), "crash_replay")
				w10_5_CopyDirForCrash(t, dir, crashDir)

				// Case A: torn trailing durable frame must fail closed with ErrCorrupt.
				tornDurableDir = filepath.Join(t.TempDir(), "crash_torn_durable")
				w10_5_CopyDirForCrash(t, crashDir, tornDurableDir)
				w10_5_AppendTornTail(t, w10_5_FindActiveCommandWALSegment(t, tornDurableDir), liveMaxBeforeCrash+1, commitlog.CommandDurabilityDurable)

				// Case B: torn trailing partial relaxed frame strictly after durable
				// prefix must truncate cleanly on reopen and recover 100% of docs.
				truncRelaxedDir = filepath.Join(t.TempDir(), "crash_trailing_partial_frame")
				w10_5_CopyDirForCrash(t, crashDir, truncRelaxedDir)
				w10_5_AppendTornTail(t, w10_5_FindActiveCommandWALSegment(t, truncRelaxedDir), liveMaxBeforeCrash+1, commitlog.CommandDurabilityRelaxed)
			}

			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			mgrOpen = false
			if err := db.Close(); err != nil {
				t.Fatalf("db.Close: %v", err)
			}
			dbOpen = false

			// Clean reopen check.
			db2, mgr2 := w10_5_OpenProfileManager(t, dir, tc.profile)
			db2Open := true
			mgr2Open := true
			t.Cleanup(func() {
				if mgr2Open {
					_ = mgr2.Close()
				}
				if db2Open {
					_ = db2.Close()
				}
			})
			verifyDocs("clean_reopen", mgr2)
			if err := mgr2.Close(); err != nil {
				t.Fatalf("mgr2.Close: %v", err)
			}
			mgr2Open = false
			if err := db2.Close(); err != nil {
				t.Fatalf("db2.Close: %v", err)
			}
			db2Open = false

			// Crash-recovery CommandWAL replay check (durable profile).
			if tc.crashCopy {
				dbCrash, mgrCrash := w10_5_OpenProfileManager(t, crashDir, tc.profile)
				dbCrashOpen := true
				mgrCrashOpen := true
				t.Cleanup(func() {
					if mgrCrashOpen {
						_ = mgrCrash.Close()
					}
					if dbCrashOpen {
						_ = dbCrash.Close()
					}
				})
				crashStats := dbCrash.Stats()
				appliedAfterReplay := w10_5_StatU64(crashStats, "treedb.command_wal.applied_lsn")
				if appliedAfterReplay <= appliedBeforeCrash || appliedAfterReplay < liveMaxBeforeCrash {
					t.Fatalf("expected CommandWAL replay to advance applied_lsn past %d (live_max=%d), got %d",
						appliedBeforeCrash, liveMaxBeforeCrash, appliedAfterReplay)
				}
				verifyDocs("crash_wal_replay", mgrCrash)
				if err := mgrCrash.Close(); err != nil {
					t.Fatalf("mgrCrash.Close: %v", err)
				}
				mgrCrashOpen = false
				if err := dbCrash.Close(); err != nil {
					t.Fatalf("dbCrash.Close: %v", err)
				}
				dbCrashOpen = false

				// Torn final durable frame must fail closed with commitlog.ErrCorrupt.
				tornOpts := treedb.OptionsForSemantic(tc.profile, tornDurableDir)
				tornOpts.MemtableMode = "cow_btree"
				tornOpts.FlushThreshold = 64 << 20
				tornOpts.ValueLog.PointerThreshold = 1 << 30
				if dbTorn, openErr := treedb.Open(tornOpts); openErr == nil {
					_ = dbTorn.Close()
					t.Fatal("expected torn trailing durable CommandWAL frame to fail closed on Open")
				} else if !errors.Is(openErr, commitlog.ErrCorrupt) {
					t.Fatalf("expected commitlog.ErrCorrupt for torn durable tail, got: %v", openErr)
				}

				// Torn trailing-partial-relaxed-frame truncation + reopen check.
				dbTrunc, mgrTrunc := w10_5_OpenProfileManager(t, truncRelaxedDir, tc.profile)
				dbTruncOpen := true
				mgrTruncOpen := true
				t.Cleanup(func() {
					if mgrTruncOpen {
						_ = mgrTrunc.Close()
					}
					if dbTruncOpen {
						_ = dbTrunc.Close()
					}
				})
				truncStats := dbTrunc.Stats()
				appliedAfterTrunc := w10_5_StatU64(truncStats, "treedb.command_wal.applied_lsn")
				if appliedAfterTrunc <= appliedBeforeCrash || appliedAfterTrunc < liveMaxBeforeCrash {
					t.Fatalf("expected torn-tail CommandWAL replay to advance applied_lsn past %d (live_max=%d), got %d",
						appliedBeforeCrash, liveMaxBeforeCrash, appliedAfterTrunc)
				}
				verifyDocs("crash_wal_trailing_partial_frame", mgrTrunc)
				if err := mgrTrunc.Close(); err != nil {
					t.Fatalf("mgrTrunc.Close: %v", err)
				}
				mgrTruncOpen = false
				if err := dbTrunc.Close(); err != nil {
					t.Fatalf("dbTrunc.Close: %v", err)
				}
				dbTruncOpen = false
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
	var disjointReady sync.WaitGroup
	disjointReady.Add(disjointWorkers)
	disjointStart := make(chan struct{})
	for d := 0; d < disjointWorkers; d++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			disjointReady.Done()
			<-disjointStart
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
	disjointReady.Wait()
	close(disjointStart)

	go func() {
		wg.Wait()
		for attempt := 0; attempt < 20; attempt++ {
			st := db.Stats()
			if w10_5_StatU64(st, "treedb.cache.cow.native_combiner_groups") > 0 &&
				w10_5_StatU64(st, "treedb.cache.cow.native_combiner_coalesced_commits") >= 2 {
				break
			}
			// Pre-stage disjoint primary-only transactions behind a ready barrier
			// so 2-vCPU CI runners still coalesce them into native combiner waves
			// while the auxiliary race workers continue running.
			txns := make([]*Transaction, disjointWorkers)
			for d := 0; d < disjointWorkers; d++ {
				tx, err := mgr.BeginTransaction()
				if err != nil {
					errCh <- err
					stopAux.Store(true)
					auxWG.Wait()
					close(doneCh)
					return
				}
				docID := []byte(fmt.Sprintf("disj-retry-%02d-%02d", attempt, d))
				if _, err := tx.Insert("w10_5_race", docID, []byte(fmt.Sprintf(`{"r":%d,"w":%d}`, attempt, d))); err != nil {
					_ = tx.Abort()
					errCh <- err
					stopAux.Store(true)
					auxWG.Wait()
					close(doneCh)
					return
				}
				txns[d] = tx
			}
			var rReady, rWG sync.WaitGroup
			rReady.Add(disjointWorkers)
			rWG.Add(disjointWorkers)
			rStart := make(chan struct{})
			waveErrCh := make(chan error, disjointWorkers)
			for d := 0; d < disjointWorkers; d++ {
				go func(idx int) {
					defer rWG.Done()
					rReady.Done()
					<-rStart
					if err := txns[idx].Commit(ctx); err != nil {
						waveErrCh <- fmt.Errorf("disjoint retry %d/%d commit: %w", attempt, idx, err)
					}
				}(d)
			}
			rReady.Wait()
			close(rStart)
			rWG.Wait()
			close(waveErrCh)
			if err, ok := <-waveErrCh; ok {
				errCh <- err
				stopAux.Store(true)
				auxWG.Wait()
				close(doneCh)
				return
			}
		}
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

func TestW10_5_NativeFlatCombinerDualCollectionManagerFenceOrderDeadlockFreedom(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, mgrA := w10_5_OpenProfileManager(t, dir, treedb.ProfileCommandWALDurable)
	backend, err := db.NativeSemanticBackend()
	if err != nil {
		_ = mgrA.Close()
		_ = db.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgrB := NewCollectionManager(backend)
	defer func() {
		_ = mgrB.Close()
		_ = mgrA.Close()
		_ = db.Close()
	}()

	if _, err := mgrA.CreateCollection(&CollectionMeta{Name: "w10_5_dual_a"}); err != nil {
		t.Fatalf("CreateCollection A: %v", err)
	}
	if _, err := mgrA.CreateCollection(&CollectionMeta{Name: "w10_5_dual_b"}); err != nil {
		t.Fatalf("CreateCollection B: %v", err)
	}
	w10_5_SeedDoc(t, mgrA, "w10_5_dual_a", "seed", []byte(`{"v":0}`))
	w10_5_SeedDoc(t, mgrB, "w10_5_dual_b", "seed", []byte(`{"v":0}`))

	const (
		workers = 16
		iters   = 15
	)
	var (
		wg      sync.WaitGroup
		auxWG   sync.WaitGroup
		stopAux atomic.Bool
		errCh   = make(chan error, workers+4)
		doneCh  = make(chan struct{})
	)

	// Concurrent BeginTransaction readers on both CollectionManagers exercising
	// both distinct nativeSeqFence RWMutexes while waves acquire them sorted by uintptr.
	for _, m := range []*CollectionManager{mgrA, mgrB} {
		auxWG.Add(1)
		go func(mgr *CollectionManager) {
			defer auxWG.Done()
			for !stopAux.Load() {
				tx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
				if err != nil {
					errCh <- err
					return
				}
				_, _ = tx.Get("w10_5_dual_a", []byte("seed"))
				_ = tx.Abort()
			}
		}(m)
	}

	// Half submit through mgrA (fence A) and half through mgrB (fence B) concurrently.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < iters; iter++ {
				useA := (id+iter)%2 == 0
				mgr := mgrA
				col := "w10_5_dual_a"
				if !useA {
					mgr = mgrB
					col = "w10_5_dual_b"
				}
				tx, err := mgr.BeginTransaction()
				if err != nil {
					errCh <- err
					return
				}
				docID := []byte(fmt.Sprintf("dual-%02d-%04d", id, iter))
				if _, err := tx.Insert(col, docID, []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, id, iter))); err != nil {
					_ = tx.Abort()
					errCh <- err
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	go func() {
		wg.Wait()
		stopAux.Store(true)
		auxWG.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-time.After(30 * time.Second):
		t.Fatal("deadlock detected in dual CollectionManager (A+B vs B+A fence) concurrent wave test")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	stats := db.Stats()
	groups := w10_5_StatU64(stats, "treedb.cache.cow.native_combiner_groups")
	if groups == 0 {
		t.Fatalf("expected dual-fence commits to coalesce into waves, got groups=%d", groups)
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

func TestW10_5_PrepareCombinedNativePrimaryDocumentGenerationExactCountAndOverflow(t *testing.T) {
	dir := t.TempDir()
	db, mgr := w10_5_OpenProfileManager(t, dir, treedb.ProfileCommandWALDurable)
	defer func() {
		_ = mgr.Close()
		_ = db.Close()
	}()

	for _, name := range []string{"w10_5_gen_a", "w10_5_gen_b", "w10_5_gen_c"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: name}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
		w10_5_SeedDoc(t, mgr, name, "seed", []byte(`{"v":0}`))
	}

	backend, err := db.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatalf("BeginNativeConditionalTxn: %v", err)
	}
	defer tx.Close()

	base, ok := tx.State().(*nativeEngineVersion)
	if !ok || base == nil {
		t.Fatalf("expected *nativeEngineVersion, got %T", tx.State())
	}
	exact := backend.AcquireSnapshot()
	defer exact.Close()

	colA, okA := base.names.Get("w10_5_gen_a")
	colB, okB := base.names.Get("w10_5_gen_b")
	colC, okC := base.names.Get("w10_5_gen_c")
	if !okA || !okB || !okC {
		t.Fatalf("missing seeded collections: a=%v b=%v c=%v", okA, okB, okC)
	}

	type bindingSpec struct {
		col *nativeCollectionState
		key string
	}
	makePlan := func(specs ...bindingSpec) *nativeJSONLogicalGroup {
		g := &nativeJSONLogicalGroup{
			bindings: make([]nativeJSONTxnBinding, len(specs)),
			count:    len(specs),
			custody:  &nativeMutationCustody{},
		}
		for i, sp := range specs {
			g.bindings[i] = nativeJSONTxnBinding{
				name:        sp.col.schema.meta.Name,
				incarnation: sp.col.incarnation,
				plan: &nativeJSONLogicalInsert{
					name:        sp.col.schema.meta.Name,
					incarnation: sp.col.incarnation,
					mutations: []memtable.COWMutation{{
						Key:   []byte(sp.key),
						Value: []byte(`{"v":1}`),
						Flags: node.FlagInline,
					}},
				},
			}
		}
		return g
	}
	releasePub := func(pub backenddb.NativeFinalizedPublication) {
		if pub.State == nil {
			return
		}
		if rec := pub.State.Release(); rec != nil && rec.Work != nil {
			comp, err := rec.Work.FinishSemanticCleanup()
			if err != nil {
				t.Fatalf("FinishSemanticCleanup: %v", err)
			}
			if comp.Refund != nil {
				comp.Refund.Close()
			}
		}
	}

	// 1) Two disjoint commits touching the same collection in one wave must
	// advance that collection's documentGeneration by +2.
	pub1, err := prepareCombinedNativePrimaryUpdates(base, exact, []backenddb.NativePrimaryBatchCombinable{
		makePlan(bindingSpec{col: colA, key: "a-1"}),
		makePlan(bindingSpec{col: colA, key: "a-2"}),
	})
	if err != nil {
		t.Fatalf("same-collection combined prepare failed: %v", err)
	}
	next1 := pub1.State.(*nativeEngineVersion)
	gotA1, _ := next1.names.Get("w10_5_gen_a")
	if got, want := gotA1.documentGeneration, colA.documentGeneration+2; got != want {
		releasePub(pub1)
		t.Fatalf("same-collection wave documentGeneration=%d, want %d (+2)", got, want)
	}
	releasePub(pub1)

	// 2) Overlapping subsets {a}, {a, b}, {b, c} in one wave must advance each
	// collection by its exact touching member count (+2, +2, +1).
	pub2, err := prepareCombinedNativePrimaryUpdates(base, exact, []backenddb.NativePrimaryBatchCombinable{
		makePlan(bindingSpec{col: colA, key: "m-a1"}),
		makePlan(bindingSpec{col: colA, key: "m-a2"}, bindingSpec{col: colB, key: "m-b1"}),
		makePlan(bindingSpec{col: colB, key: "m-b2"}, bindingSpec{col: colC, key: "m-c1"}),
	})
	if err != nil {
		t.Fatalf("multi-collection subset combined prepare failed: %v", err)
	}
	next2 := pub2.State.(*nativeEngineVersion)
	gotA2, _ := next2.names.Get("w10_5_gen_a")
	gotB2, _ := next2.names.Get("w10_5_gen_b")
	gotC2, _ := next2.names.Get("w10_5_gen_c")
	if gotA2.documentGeneration != colA.documentGeneration+2 {
		releasePub(pub2)
		t.Fatalf("colA documentGeneration=%d, want %d (+2)", gotA2.documentGeneration, colA.documentGeneration+2)
	}
	if gotB2.documentGeneration != colB.documentGeneration+2 {
		releasePub(pub2)
		t.Fatalf("colB documentGeneration=%d, want %d (+2)", gotB2.documentGeneration, colB.documentGeneration+2)
	}
	if gotC2.documentGeneration != colC.documentGeneration+1 {
		releasePub(pub2)
		t.Fatalf("colC documentGeneration=%d, want %d (+1)", gotC2.documentGeneration, colC.documentGeneration+1)
	}
	releasePub(pub2)

	// 3) Overflow check: documentGeneration == ^uint64(0)-1 with 2 touching members
	// must fail closed with ErrCOWCapacity before WAL LSN assignment.
	origGen := colA.documentGeneration
	colA.documentGeneration = ^uint64(0) - 1
	defer func() { colA.documentGeneration = origGen }()
	pub3, err := prepareCombinedNativePrimaryUpdates(base, exact, []backenddb.NativePrimaryBatchCombinable{
		makePlan(bindingSpec{col: colA, key: "ovf-1"}),
		makePlan(bindingSpec{col: colA, key: "ovf-2"}),
	})
	if !errors.Is(err, memtable.ErrCOWCapacity) || pub3.State != nil {
		releasePub(pub3)
		t.Fatalf("expected ErrCOWCapacity with nil State on uint64 generation overflow, got state=%v err=%v", pub3.State != nil, err)
	}
}
