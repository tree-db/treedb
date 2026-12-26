package caching

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/txnhistory"
)

func openCOWCombinerFixture(t testing.TB, dir string, wal bool, durability backenddb.DurabilityMode, shards int, ptrThreshold int) (*DB, *backenddb.DB, *transactionowner.Owner) {
	t.Helper()
	if dir == "" {
		dir = t.TempDir()
	}
	if shards <= 0 {
		shards = 4
	}
	if ptrThreshold <= 0 {
		ptrThreshold = 1 << 30
	}
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                    filepath.Join(dir, "backend"),
		CommandWAL:             wal,
		Durability:             durability,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := transactionowner.New()
	if err := backend.BindPrivateCOWOwner(owner); err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	limits := memtable.DefaultCOWLimits()
	limits.MaxTotalBytes = 128 << 20
	limits.MaxInFlightBytes = 64 << 20
	limits.MaxRetiredBytes = 64 << 20
	limits.MaxGenerationBytes = 32 << 20
	limits.MaxGenerations = 256
	limits.MaxSources = 256
	db, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		MemtableMode:             "cow_btree",
		DisableWAL:               !wal,
		AllowUnsafe:              true,
		ExternalCommandWAL:       wal,
		MemtableShards:           shards,
		COWMemtableLimits:        limits,
		FlushThreshold:           64 << 20,
		ValueLogPointerThreshold: ptrThreshold,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatal(err)
	}
	if err := backend.BindNativeSemanticBridge(owner, db); err != nil {
		_ = db.Close()
		_ = backend.Close()
		t.Fatal(err)
	}
	return db, backend, owner
}

func cowCombinerWriteBatch(db *DB, backend *backenddb.DB, owner *transactionowner.Owner, wal bool, syncWrite bool, appendErrHook func(seq int) error, seqCounter *atomic.Int64, kvPairs [][2][]byte, deletes [][]byte) error {
	b := db.NewBatchWithSize(len(kvPairs) + len(deletes))
	defer b.Close()
	for _, kv := range kvPairs {
		if err := b.Set(kv[0], kv[1]); err != nil {
			return err
		}
	}
	for _, k := range deletes {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	if !wal {
		if syncWrite {
			return b.WriteSync()
		}
		return b.Write()
	}
	if err := b.AuthorizeCOWAppend(owner); err != nil {
		return err
	}
	err := b.WriteAfterCommandWALAppendWithPreparedRevision(syncWrite, func() error {
		if appendErrHook != nil && seqCounter != nil {
			if hookErr := appendErrHook(int(seqCounter.Add(1))); hookErr != nil {
				return hookErr
			}
		}
		if err := b.AcquireCOWAppendGuard(owner); err != nil {
			return err
		}
		mode := backenddb.RawKVCommandWALAppendRelaxed
		if syncWrite {
			mode = backenddb.RawKVCommandWALAppendDurable
		}
		lsn, appErr := backend.AppendPreparedRawKVUnderGuard(
			b.COWAppendGuard(),
			func() error {
				b.AssignExternalCommandWALPointRevisions()
				return b.PrepareExternalCommandWALPublication()
			},
			b.ExternalCommandWALFinalizer(),
			b.Replay,
			len(kvPairs)+len(deletes),
			mode,
		)
		if rErr := b.RecordCOWAppend(owner, lsn, appErr, syncWrite && appErr == nil); appErr == nil {
			appErr = rErr
		}
		return appErr
	})
	b.CompleteCOWAcknowledgement(owner, syncWrite, err)
	return err
}

func statU64(stats map[string]string, key string) uint64 {
	v, _ := strconv.ParseUint(stats[key], 10, 64)
	return v
}

func TestCOWFlatCombiner_LinearizabilityAndFallback(t *testing.T) {
	t.Run("Concurrent64HotKeysAndSnapshots", func(t *testing.T) {
		db, backend, owner := openCOWCombinerFixture(t, "", false, backenddb.DurabilityWALOffRelaxed, 4, 1<<30)
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
			}
			_ = backend.Close()
		}()

		const (
			workers = 64
			iters   = 40
			hotKeys = 8
		)
		var (
			wg        sync.WaitGroup
			errCh     = make(chan error, workers+8)
			stopReads atomic.Bool
			lastVals  sync.Map
		)

		// Snapshot readers verify monotonic point-in-time isolation across hot keys
		// written by the same coalesced batch: within a single snapshot, each
		// writer's own pair (pairA:<w>, pairB:<w>) must always have matching versions.
		var readerWG sync.WaitGroup
		for r := 0; r < 4; r++ {
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				prevSeq := uint64(0)
				for !stopReads.Load() {
					snap := db.AcquireSnapshot()
					if snap == nil {
						continue
					}
					seq := snap.cowCut.logicalSeq
					if seq < prevSeq {
						snap.Close()
						errCh <- fmt.Errorf("non-monotonic snapshot seq: got %d < prev %d", seq, prevSeq)
						return
					}
					prevSeq = seq
					for w := 0; w < workers; w++ {
						ka := []byte(fmt.Sprintf("pairA:%02d", w))
						kb := []byte(fmt.Sprintf("pairB:%02d", w))
						va, errA := snap.Get(ka)
						vb, errB := snap.Get(kb)
						missA := errors.Is(errA, tree.ErrKeyNotFound)
						missB := errors.Is(errB, tree.ErrKeyNotFound)
						if (errA != nil && !missA) || (errB != nil && !missB) {
							snap.Close()
							errCh <- fmt.Errorf("snapshot get error: %v / %v", errA, errB)
							return
						}
						if missA != missB || (!missA && !bytes.Equal(va, vb)) {
							snap.Close()
							errCh <- fmt.Errorf("torn snapshot for worker %d: pairA=%q(%v) pairB=%q(%v) (seq=%d)", w, va, errA, vb, errB, seq)
							return
						}
					}
					snap.Close()
				}
			}()
		}

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 1; i <= iters; i++ {
					ver := []byte(fmt.Sprintf("%02d:%04d", id, i))
					hot := []byte(fmt.Sprintf("hot:%02d", (id+i)%hotKeys))
					pairs := [][2][]byte{
						{[]byte(fmt.Sprintf("pairA:%02d", id)), ver},
						{[]byte(fmt.Sprintf("pairB:%02d", id)), ver},
						{hot, ver},
					}
					if err := cowCombinerWriteBatch(db, backend, owner, false, false, nil, nil, pairs, nil); err != nil {
						errCh <- fmt.Errorf("worker %d iter %d: %w", id, i, err)
						return
					}
					lastVals.Store(id, ver)
				}
			}(w)
		}
		wg.Wait()
		stopReads.Store(true)
		readerWG.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		for w := 0; w < workers; w++ {
			want := []byte(fmt.Sprintf("%02d:%04d", w, iters))
			gotA, err := db.Get([]byte(fmt.Sprintf("pairA:%02d", w)))
			if err != nil || !bytes.Equal(gotA, want) {
				t.Fatalf("pairA:%02d got=%q err=%v want=%q", w, gotA, err, want)
			}
			gotB, err := db.Get([]byte(fmt.Sprintf("pairB:%02d", w)))
			if err != nil || !bytes.Equal(gotB, want) {
				t.Fatalf("pairB:%02d got=%q err=%v want=%q", w, gotB, err, want)
			}
		}

		stats := db.Stats()
		groups := statU64(stats, "treedb.cache.cow.combiner_groups")
		coalesced := statU64(stats, "treedb.cache.cow.combiner_coalesced_commits")
		t.Logf("c=64 hot-key stats: groups=%d coalesced=%d fallbacks=%s",
			groups, coalesced, stats["treedb.cache.cow.combiner_fallbacks"])
		if groups == 0 || coalesced < 2 {
			t.Fatalf("expected flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
		}
	})

	t.Run("PressureFallback", func(t *testing.T) {
		db, backend, owner := openCOWCombinerFixture(t, "", false, backenddb.DurabilityWALOffRelaxed, 4, 1<<30)
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
			}
			_ = backend.Close()
		}()

		// Hold writerMu + active so all 16 writers queue into a single wave,
		// then force mutableBytes above flush threshold so cowCombinerGroupPreflight
		// cleanly returns fallbackStandalone=true to the entire wave.
		db.cow.writerMu.Lock()
		db.cowCombiner.mu.Lock()
		db.cowCombiner.active = true
		db.cowCombiner.mu.Unlock()
		db.mutableBytes.Store(db.mutableFlushThreshold() + 1)

		const workers = 16
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				k := []byte(fmt.Sprintf("fb:%02d", id))
				v := []byte(fmt.Sprintf("val:%02d", id))
				if err := cowCombinerWriteBatch(db, backend, owner, false, false, nil, nil, [][2][]byte{{k, v}}, nil); err != nil {
					errCh <- err
				}
			}(w)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if db.cowCombiner.queued.Load() >= workers {
				break
			}
			time.Sleep(time.Millisecond)
		}
		db.cow.writerMu.Unlock()
		db.cowCombiner.releaseOrHandoff()
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("pressure fallback write failed: %v", err)
		}
		for w := 0; w < workers; w++ {
			k := []byte(fmt.Sprintf("fb:%02d", w))
			want := []byte(fmt.Sprintf("val:%02d", w))
			got, err := db.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s got=%q err=%v want=%q", k, got, err, want)
			}
		}
		stats := db.Stats()
		fallbacks := statU64(stats, "treedb.cache.cow.combiner_fallbacks")
		t.Logf("pressure fallback stats: groups=%s coalesced=%s fallbacks=%d",
			stats["treedb.cache.cow.combiner_groups"],
			stats["treedb.cache.cow.combiner_coalesced_commits"],
			fallbacks)
		if fallbacks == 0 {
			t.Fatalf("expected combiner_fallbacks > 0 under mutableBytes pressure")
		}
	})

	t.Run("MidGroupPreAssignmentErrorCommitsPrefixAndFallbacksTail", func(t *testing.T) {
		db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 1<<30)
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
			}
			_ = backend.Close()
		}()

		injectedErr := errors.New("injected pre-assignment append failure")
		// Hold writerMu to assemble a deterministic queued group of 4 batches.
		db.cow.writerMu.Lock()
		db.cowCombiner.mu.Lock()
		db.cowCombiner.active = true
		db.cowCombiner.mu.Unlock()

		var (
			wg        sync.WaitGroup
			seq       atomic.Int64
			results   [4]error
			leaderHit = make(chan struct{}, 1)
		)
		// Leader will be index 0; pre-enqueue 3 followers after it so group has 4.
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx == 0 {
					close(leaderHit)
				}
				k := []byte(fmt.Sprintf("mid:%02d", idx))
				v := []byte(fmt.Sprintf("v:%02d", idx))
				hook := func(_ int) error {
					if idx == 2 {
						return injectedErr
					}
					return nil
				}
				results[idx] = cowCombinerWriteBatch(db, backend, owner, true, false, hook, &seq, [][2][]byte{{k, v}}, nil)
			}(i)
		}
		<-leaderHit
		// Wait until at least 3 followers are queued in the combiner.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if db.cowCombiner.queued.Load() >= 3 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		db.cow.writerMu.Unlock()
		db.cowCombiner.releaseOrHandoff()
		wg.Wait()

		if !errors.Is(results[2], injectedErr) {
			t.Fatalf("batch 2 error = %v, want %v", results[2], injectedErr)
		}
		for _, idx := range []int{0, 1, 3} {
			if results[idx] != nil {
				t.Fatalf("batch %d failed unexpectedly: %v", idx, results[idx])
			}
			got, err := db.Get([]byte(fmt.Sprintf("mid:%02d", idx)))
			want := []byte(fmt.Sprintf("v:%02d", idx))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("mid:%02d got=%q err=%v want=%q", idx, got, err, want)
			}
		}
		if got, err := db.Get([]byte("mid:02")); err != nil || got != nil {
			t.Fatalf("failed batch key mid:02 persisted: got=%q err=%v", got, err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("checkpoint after mid-group pre-assignment failure: %v", err)
		}
	})

	t.Run("MidGroupPostAssignmentErrorPoisonsFailClosed", func(t *testing.T) {
		db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 1<<30)
		defer func() {
			_ = db.Close()
			if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
			}
			_ = backend.Close()
		}()

		poisonErr := errors.New("injected post-assignment failure")
		b1 := db.NewBatchWithSize(1)
		_ = b1.Set([]byte("p:1"), []byte("v1"))
		_ = b1.AuthorizeCOWAppend(owner)
		b2 := db.NewBatchWithSize(1)
		_ = b2.Set([]byte("p:2"), []byte("v2"))
		_ = b2.AuthorizeCOWAppend(owner)

		// Force a 2-batch wave where batch 2 records an Assigned LSN then returns error.
		var wg sync.WaitGroup
		var err1, err2 error
		wg.Add(2)
		go func() {
			defer wg.Done()
			err1 = b1.WriteAfterCommandWALAppendWithPreparedRevision(false, func() error {
				if err := b1.AcquireCOWAppendGuard(owner); err != nil {
					return err
				}
				lsn, appErr := backend.AppendPreparedRawKVUnderGuard(
					b1.COWAppendGuard(),
					func() error {
						b1.AssignExternalCommandWALPointRevisions()
						return b1.PrepareExternalCommandWALPublication()
					},
					b1.ExternalCommandWALFinalizer(),
					b1.Replay,
					1,
					backenddb.RawKVCommandWALAppendRelaxed,
				)
				if rErr := b1.RecordCOWAppend(owner, lsn, appErr, false); appErr == nil {
					appErr = rErr
				}
				return appErr
			})
		}()
		go func() {
			defer wg.Done()
			err2 = b2.WriteAfterCommandWALAppendWithPreparedRevision(false, func() error {
				if err := b2.AcquireCOWAppendGuard(owner); err != nil {
					return err
				}
				lsn, appErr := backend.AppendPreparedRawKVUnderGuard(
					b2.COWAppendGuard(),
					func() error {
						b2.AssignExternalCommandWALPointRevisions()
						return b2.PrepareExternalCommandWALPublication()
					},
					b2.ExternalCommandWALFinalizer(),
					b2.Replay,
					1,
					backenddb.RawKVCommandWALAppendRelaxed,
				)
				if lsn != 0 && appErr == nil {
					_ = b2.RecordCOWAppend(owner, lsn, poisonErr, false)
					return poisonErr
				}
				return appErr
			})
		}()
		wg.Wait()
		_ = b1.Close()
		_ = b2.Close()

		if err2 == nil {
			t.Fatalf("expected post-assignment failure on b2, got nil (err1=%v)", err1)
		}
		// Subsequent writes MUST fail closed (recovery required / poisoned).
		err3 := cowCombinerWriteBatch(db, backend, owner, true, false, nil, nil, [][2][]byte{{[]byte("p:3"), []byte("v3")}}, nil)
		if err3 == nil {
			t.Fatalf("expected subsequent write after post-assignment failure to fail closed")
		}
	})
}

func TestCOWFlatCombiner_CrashRecoveryAndDurableSync64(t *testing.T) {
	for _, tc := range []struct {
		name       string
		durability backenddb.DurabilityMode
		syncWrite  bool
	}{
		{name: "Relaxed", durability: backenddb.DurabilityWALOnRelaxed, syncWrite: false},
		{name: "DurableSync", durability: backenddb.DurabilityDurable, syncWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db, backend, owner := openCOWCombinerFixture(t, dir, true, tc.durability, 4, 1<<30)

			const (
				workers = 64
				iters   = 12
			)
			var (
				wg    sync.WaitGroup
				errCh = make(chan error, workers)
			)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for i := 1; i <= iters; i++ {
						doSync := tc.syncWrite || (i%4 == 0)
						k := []byte(fmt.Sprintf("cr:%02d:%03d", id, i))
						v := []byte(fmt.Sprintf("val:%02d:%03d", id, i))
						var deletes [][]byte
						if i > 2 {
							deletes = [][]byte{[]byte(fmt.Sprintf("cr:%02d:%03d", id, i-2))}
						}
						if err := cowCombinerWriteBatch(db, backend, owner, true, doSync, nil, nil, [][2][]byte{{k, v}}, deletes); err != nil {
							errCh <- fmt.Errorf("worker %d iter %d: %w", id, i, err)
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
			t.Logf("%s c=64 stats: groups=%s coalesced=%s fallbacks=%s",
				tc.name,
				stats["treedb.cache.cow.combiner_groups"],
				stats["treedb.cache.cow.combiner_coalesced_commits"],
				stats["treedb.cache.cow.combiner_fallbacks"])

			if err := db.Checkpoint(); err != nil {
				t.Fatalf("checkpoint: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
			}
			if err := backend.Close(); err != nil {
				t.Fatalf("close backend: %v", err)
			}

			// Reopen and verify every final key state matches exact ordered execution.
			db2, backend2, _ := openCOWCombinerFixture(t, dir, true, tc.durability, 4, 1<<30)
			defer func() {
				_ = db2.Close()
				_ = backend2.Close()
			}()
			for w := 0; w < workers; w++ {
				for i := 1; i <= iters; i++ {
					k := []byte(fmt.Sprintf("cr:%02d:%03d", w, i))
					got, err := db2.Get(k)
					if err != nil {
						t.Fatalf("reopen get %s: %v", k, err)
					}
					if i <= iters-2 {
						if got != nil {
							t.Fatalf("deleted key %s resurrected after reopen: %q", k, got)
						}
					} else {
						want := []byte(fmt.Sprintf("val:%02d:%03d", w, i))
						if !bytes.Equal(got, want) {
							t.Fatalf("reopen key %s got=%q want=%q", k, got, want)
						}
					}
				}
			}
		})
	}
}

func keyForShard(db *DB, prefix string, targetShard int) []byte {
	for i := 0; i < 10000; i++ {
		k := []byte(fmt.Sprintf("%s:%04d", prefix, i))
		if db.shardIndex(k) == targetShard {
			return k
		}
	}
	panic("could not find key for target shard")
}

func TestCOWFlatCombiner_ValueLogPointersAndMidGroupPreAssignShardMismatch(t *testing.T) {
	db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 32)
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
		}
		_ = backend.Close()
	}()

	k0 := keyForShard(db, "ptr0", 0)
	k1 := keyForShard(db, "ptr1", 1)
	k2 := keyForShard(db, "ptr2", 2)
	v0 := bytes.Repeat([]byte("a"), 16)  // inline on shard 0
	v1 := bytes.Repeat([]byte("b"), 128) // pointer on shard 1 (fails pre-assignment)
	v2 := bytes.Repeat([]byte("c"), 128) // pointer on shard 2 (falls back standalone)

	injectedErr := errors.New("injected pre-assignment failure on shard 1 pointer batch")
	db.cow.writerMu.Lock()
	db.cowCombiner.mu.Lock()
	db.cowCombiner.active = true
	db.cowCombiner.mu.Unlock()

	var (
		wg      sync.WaitGroup
		results [3]error
	)
	enqueueInOrder := func(idx int, k, v []byte, hook func(int) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var seq atomic.Int64
			results[idx] = cowCombinerWriteBatch(db, backend, owner, true, false, hook, &seq, [][2][]byte{{k, v}}, nil)
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if db.cowCombiner.queued.Load() >= int32(idx+1) {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	enqueueInOrder(0, k0, v0, nil)
	enqueueInOrder(1, k1, v1, func(int) error { return injectedErr })
	enqueueInOrder(2, k2, v2, nil)

	db.cow.writerMu.Unlock()
	db.cowCombiner.releaseOrHandoff()
	wg.Wait()

	if results[0] != nil {
		t.Fatalf("b0 failed: %v", results[0])
	}
	if !errors.Is(results[1], injectedErr) {
		t.Fatalf("b1 err=%v, want %v", results[1], injectedErr)
	}
	if results[2] != nil {
		t.Fatalf("b2 failed: %v", results[2])
	}
	if got, err := db.Get(k0); err != nil || !bytes.Equal(got, v0) {
		t.Fatalf("k0 got=%q err=%v want=%q", got, err, v0)
	}
	if got, err := db.Get(k1); err != nil || got != nil {
		t.Fatalf("k1 persisted despite pre-assign failure: got=%q err=%v", got, err)
	}
	if got, err := db.Get(k2); err != nil || !bytes.Equal(got, v2) {
		t.Fatalf("k2 got=%q err=%v want=%q", got, err, v2)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
}

func TestCOWFlatCombiner_SameKeyWaveRevisionMonotonicity(t *testing.T) {
	db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 1<<30)
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
		}
		_ = backend.Close()
	}()

	key := []byte("same-key-wave")
	db.cow.writerMu.Lock()
	db.cowCombiner.mu.Lock()
	db.cowCombiner.active = true
	db.cowCombiner.mu.Unlock()

	const n = 4
	var (
		wg      sync.WaitGroup
		results [n]error
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			val := []byte(fmt.Sprintf("v-%d", idx))
			results[idx] = cowCombinerWriteBatch(db, backend, owner, true, false, nil, nil, [][2][]byte{{key, val}}, nil)
		}(i)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if db.cowCombiner.queued.Load() >= int32(i+1) {
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
	db.cow.writerMu.Unlock()
	db.cowCombiner.releaseOrHandoff()
	wg.Wait()

	for i := 0; i < n; i++ {
		if results[i] != nil {
			t.Fatalf("batch %d failed: %v", i, results[i])
		}
	}
	got, err := db.Get(key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if !bytes.Equal(got, []byte("v-3")) {
		t.Fatalf("same-key final value got=%q want=%q", got, "v-3")
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("nil snapshot")
	}
	defer snap.Close()
	_, rev, err := snap.GetVersioned(key)
	if err != nil {
		t.Fatalf("GetVersioned: %v", err)
	}
	if rev == 0 {
		t.Fatalf("expected non-zero revision for same-key wave write")
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
}

func TestCOWFlatCombiner_PanicUnwindNeverFalseAcksFollowers(t *testing.T) {
	db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 1<<30)
	defer func() {
		_ = db.Close()
		if s := db.COWMemoryStats(); s.TotalBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("COWBudget leak after Close: TotalBytes=%d ExternalLeases=%d", s.TotalBytes, s.ExternalLeases)
		}
		_ = backend.Close()
	}()

	db.cowCombiner.onWaveAfterAssignForTest = func(assignedCount int) {
		if assignedCount >= 2 {
			panic("injected mid-wave panic after WAL assignment")
		}
	}

	db.cow.writerMu.Lock()
	db.cowCombiner.mu.Lock()
	db.cowCombiner.active = true
	db.cowCombiner.mu.Unlock()

	var (
		wg       sync.WaitGroup
		results  [3]error
		panicked atomic.Int32
	)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer func() {
				if recover() != nil {
					panicked.Add(1)
				}
			}()
			k := []byte(fmt.Sprintf("pn:%d", idx))
			v := []byte(fmt.Sprintf("pv:%d", idx))
			results[idx] = cowCombinerWriteBatch(db, backend, owner, true, false, nil, nil, [][2][]byte{{k, v}}, nil)
		}(i)
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if db.cowCombiner.queued.Load() >= int32(i+1) {
				break
			}
			time.Sleep(time.Millisecond)
		}
	}
	db.cow.writerMu.Unlock()
	db.cowCombiner.releaseOrHandoff()
	wg.Wait()

	if panicked.Load() == 0 {
		t.Fatal("expected wave leader to panic")
	}
	for i := 0; i < 3; i++ {
		if results[i] == nil && panicked.Load() == 0 {
			t.Fatalf("batch %d returned nil error during panicked wave", i)
		}
	}
	// Non-panicking followers must receive non-nil error (never false ACK!).
	for i := 1; i < 3; i++ {
		if results[i] == nil {
			t.Fatalf("follower %d received nil error (false ACK) during panicked wave!", i)
		}
	}
	if !db.cowCombiner.poisoned.Load() {
		t.Fatal("expected combiner to be poisoned after mid-wave panic")
	}
	if err := cowCombinerWriteBatch(db, backend, owner, true, false, nil, nil, [][2][]byte{{[]byte("after"), []byte("x")}}, nil); err == nil {
		t.Fatal("expected subsequent write after panic poison to fail closed")
	}
}

func TestCOWFlatCombiner_PublishAcceptedWavePreSwapPoisonLeavesCutIntact(t *testing.T) {
	db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 1<<30)
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()
	// Seed one committed baseline key so c.cut has known pre-wave state.
	if err := cowCombinerWriteBatch(db, backend, owner, true, false, nil, nil, [][2][]byte{{[]byte("base"), []byte("ok")}}, nil); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	preCut := db.cow.liveCut.Load()
	preSeq := preCut.logicalSeq
	preFrontiers := db.cow.prefix.LogicalFrontiers()

	poisonErr := errors.New("pre-swap accepted poison")
	db.cowCombiner.onWaveAfterAssignForTest = func(assignedCount int) {
		if assignedCount < 2 {
			t.Errorf("expected coalesced wave >= 2, got %d", assignedCount)
		}
		db.cow.prefix.PoisonAccepted(poisonErr)
	}
	defer func() { db.cowCombiner.onWaveAfterAssignForTest = nil }()

	db.cowCombiner.mu.Lock()
	db.cowCombiner.active = true
	db.cowCombiner.mu.Unlock()

	const waveN = 3
	release := make(chan struct{})
	var ready atomic.Int32
	errs := make([]error, waveN)
	var wg sync.WaitGroup
	for i := 0; i < waveN; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ready.Add(1)
			<-release
			key := fmt.Sprintf("wave-%d", i)
			errs[i] = cowCombinerWriteBatch(db, backend, owner, true, false, nil, nil, [][2][]byte{{[]byte(key), []byte("val")}}, nil)
		}(i)
	}
	for ready.Load() < waveN {
		runtime.Gosched()
	}
	close(release)
	for db.cowCombiner.queued.Load() < waveN {
		runtime.Gosched()
	}
	db.cowCombiner.releaseOrHandoff()
	wg.Wait()

	for i, err := range errs {
		if !errors.Is(err, poisonErr) {
			t.Fatalf("wave[%d] err=%v, want %v", i, err, poisonErr)
		}
	}
	// Live cut must remain the untouched pre-wave cut (never swapped, never double-drained).
	postCut := db.cow.liveCut.Load()
	if postCut != preCut || postCut.logicalSeq != preSeq {
		t.Fatalf("live cut changed after pre-swap poison: pre=%p/%d post=%p/%d", preCut, preSeq, postCut, postCut.logicalSeq)
	}
	postFrontiers := db.cow.prefix.LogicalFrontiers()
	if postFrontiers != preFrontiers {
		t.Fatalf("frontiers changed after pre-swap poison: pre=%+v post=%+v", preFrontiers, postFrontiers)
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	v, err := snap.Get([]byte("base"))
	if err != nil || string(v) != "ok" {
		_ = snap.Close()
		t.Fatalf("baseline key unreadable after pre-swap poison: v=%q err=%v", v, err)
	}
	if _, err := snap.Get([]byte("wave-0")); !errors.Is(err, tree.ErrKeyNotFound) {
		_ = snap.Close()
		t.Fatalf("wave key leaked into live cut after pre-swap poison: err=%v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
}

func BenchmarkCOWFlatCombiner_Concurrent64(b *testing.B) {
	for _, tc := range []struct {
		name       string
		wal        bool
		durability backenddb.DurabilityMode
		syncWrite  bool
		conc       int
	}{
		{name: "Relaxed/c1", wal: true, durability: backenddb.DurabilityWALOnRelaxed, syncWrite: false, conc: 1},
		{name: "Relaxed/c16", wal: true, durability: backenddb.DurabilityWALOnRelaxed, syncWrite: false, conc: 16},
		{name: "Relaxed/c64", wal: true, durability: backenddb.DurabilityWALOnRelaxed, syncWrite: false, conc: 64},
		{name: "Durable/c1", wal: true, durability: backenddb.DurabilityDurable, syncWrite: true, conc: 1},
		{name: "Durable/c16", wal: true, durability: backenddb.DurabilityDurable, syncWrite: true, conc: 16},
		{name: "Durable/c64", wal: true, durability: backenddb.DurabilityDurable, syncWrite: true, conc: 64},
	} {
		b.Run(tc.name, func(b *testing.B) {
			db, backend, owner := openCOWCombinerFixture(b, "", tc.wal, tc.durability, 4, 1<<30)
			defer func() {
				_ = db.Close()
				_ = backend.Close()
			}()
			val := bytes.Repeat([]byte("v"), 64)
			var seq atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			if tc.conc == 1 {
				var k [16]byte
				for i := 0; i < b.N; i++ {
					n := seq.Add(1)
					k[0] = byte(n >> 56)
					k[1] = byte(n >> 48)
					k[2] = byte(n >> 40)
					k[3] = byte(n >> 32)
					k[4] = byte(n >> 24)
					k[5] = byte(n >> 16)
					k[6] = byte(n >> 8)
					k[7] = byte(n)
					if err := cowCombinerWriteBatch(db, backend, owner, tc.wal, tc.syncWrite, nil, nil, [][2][]byte{{k[:], val}}, nil); err != nil {
						b.Fatal(err)
					}
				}
			} else {
				remaining := atomic.Int64{}
				remaining.Store(int64(b.N))
				var wg sync.WaitGroup
				errCh := make(chan error, tc.conc)
				for w := 0; w < tc.conc; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						var k [16]byte
						for remaining.Add(-1) >= 0 {
							n := seq.Add(1)
							k[0] = byte(n >> 56)
							k[1] = byte(n >> 48)
							k[2] = byte(n >> 40)
							k[3] = byte(n >> 32)
							k[4] = byte(n >> 24)
							k[5] = byte(n >> 16)
							k[6] = byte(n >> 8)
							k[7] = byte(n)
							if err := cowCombinerWriteBatch(db, backend, owner, tc.wal, tc.syncWrite, nil, nil, [][2][]byte{{k[:], val}}, nil); err != nil {
								select {
								case errCh <- err:
								default:
								}
								return
							}
						}
					}()
				}
				wg.Wait()
				close(errCh)
				if err := <-errCh; err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			stats := db.Stats()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "ops/s")
			b.ReportMetric(float64(statU64(stats, "treedb.cache.cow.combiner_groups")), "groups")
			b.ReportMetric(float64(statU64(stats, "treedb.cache.cow.combiner_coalesced_commits")), "coalesced")
			b.ReportMetric(float64(statU64(stats, "treedb.cache.cow.txn.commit_wait_ns"))/float64(max(1, b.N)), "wait_ns/op")
		})
	}
}

func TestW13_4_NativeWaveScratchClearedOnRelease(t *testing.T) {
	s := acquireNativeWaveScratch()
	s.activeGroup = cowCombinerActiveGroup{member0Attempted: true}
	s.seqFenceUnlocks[0] = func() {}
	s.detachedOpenings[0] = &cowReadCut{}
	s.accepted[0] = &cowCombinerReq{}
	s.waveMembers[0] = backenddb.NativeCommandWALWaveMember{AppendFrame: func(bool) (uint64, error) { return 1, nil }}
	s.combinedCutStorage = cowPreparedCut{consumed: true}
	s.descs[0] = rootpublication.AcceptedDescriptor{Sequence: 42}
	s.trialIncs[0] = 7
	s.trialNumIncs = 1
	s.memberMuts = 3
	s.totalMutations = 9
	s.writeKeys[nativeWavePointKey{key: "w"}] = struct{}{}
	s.readKeys[nativeWavePointKey{key: "r"}] = struct{}{}
	s.primaryKeys[nativeWavePrimaryKey{incarnation: 1, key: "p"}] = struct{}{}
	s.trialPrimary = append(s.trialPrimary, nativeWavePrimaryKey{incarnation: 1, key: "p"})
	s.plans = append(s.plans, nil)

	releaseNativeWaveScratch(s)
	if s.activeGroup.member0Attempted ||
		s.seqFenceUnlocks[0] != nil ||
		s.detachedOpenings[0] != nil ||
		s.accepted[0] != nil ||
		s.waveMembers[0].AppendFrame != nil ||
		s.combinedCutStorage.consumed ||
		s.descs[0].Sequence != 0 ||
		s.trialIncs[0] != 0 ||
		s.trialNumIncs != 0 ||
		s.memberMuts != 0 ||
		s.totalMutations != 0 ||
		len(s.writeKeys) != 0 ||
		len(s.readKeys) != 0 ||
		len(s.primaryKeys) != 0 ||
		len(s.trialPrimary) != 0 ||
		len(s.plans) != 0 ||
		s.inspectFn == nil {
		t.Fatalf("releaseNativeWaveScratch did not clear all hosted fields cleanly")
	}

	// Oversized discard path must also clear every hosted field plus inspectFn.
	oversized := &nativeWaveScratch{
		writeKeys:       make(map[nativeWavePointKey]struct{}, 1),
		readKeys:        make(map[nativeWavePointKey]struct{}, 1),
		primaryKeys:     make(map[nativeWavePrimaryKey]struct{}, 1),
		trialPrimary:    make([]nativeWavePrimaryKey, 0, cowNativeFlatCombinerMaxRetainCap+1),
		combinedEffects: make([]txnhistory.Effect, 0, 1),
		plans:           make([]backenddb.NativePrimaryBatchCombinable, 0, 1),
	}
	oversized.inspectFn = oversized.inspectPrimaryKey
	oversized.seqFenceUnlocks[0] = func() {}
	oversized.detachedOpenings[0] = &cowReadCut{}
	oversized.accepted[0] = &cowCombinerReq{}
	oversized.combinedCutStorage = cowPreparedCut{consumed: true}
	releaseNativeWaveScratch(oversized)
	if oversized.seqFenceUnlocks[0] != nil ||
		oversized.detachedOpenings[0] != nil ||
		oversized.accepted[0] != nil ||
		oversized.combinedCutStorage.consumed ||
		oversized.inspectFn != nil {
		t.Fatalf("oversized releaseNativeWaveScratch did not clear hosted fields")
	}
}
