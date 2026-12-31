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
	"treedb.dev/internal/commitlog"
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
	s.pointFlags[nativeWavePointKey{key: "w"}] = nativeWavePointWrite | nativeWavePointNonRebaseWrite
	s.pointFlags[nativeWavePointKey{key: "r"}] = nativeWavePointRead
	s.primaryState[nativeWavePrimaryKey{incarnation: 1, key: "p"}] = nativeWavePrimaryState{doc: []byte("d"), hasDoc: true, nonRebase: true}
	s.trialPrimary = append(s.trialPrimary, nativeWavePrimaryKey{incarnation: 1, key: "p"})
	s.pendingReencodeDocs = append(s.pendingReencodeDocs, backenddb.NativeWaveRebasedDoc{Incarnation: 1, Key: []byte("k"), Doc: []byte("d")})
	s.pendingReencodes = append(s.pendingReencodes, nativeWavePendingReencode{req: &cowCombinerReq{}, startIdx: 0, endIdx: 1})
	s.effectRanges[0] = nativeWaveEffectRangeNS{
		ns:     txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 2, Domain: 1, Interpretation: 1},
		active: true,
		used:   true,
		spans:  []nativeWaveEffectSpan{{minKey: "a", maxKey: "z", effs: []txnhistory.Effect{{Key: []byte("a")}}}},
	}
	s.numEffectRanges = 1
	s.primaryRanges[0] = nativeWavePrimaryRangeInc{
		incarnation: 2,
		active:      true,
		used:        true,
		spans:       []nativeWavePrimarySpan{{minKey: "a", maxKey: "z", start: 0, end: 1}},
		keys:        []string{"a"},
	}
	s.numPrimaryRanges = 1
	s.trialPrimaryRanges[0] = nativeWaveTrialPrimaryRange{
		incarnation: 2,
		slotIdx:     0,
		active:      true,
		firstKey:    "b",
		lastKey:     "b",
		keyStart:    1,
		hasKeys:     true,
		keys:        []string{"b"},
	}
	s.numTrialPrimaryRanges = 1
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
		len(s.pointFlags) != 0 ||
		len(s.primaryState) != 0 ||
		len(s.trialPrimary) != 0 ||
		len(s.pendingReencodeDocs) != 0 ||
		len(s.pendingReencodes) != 0 ||
		s.numEffectRanges != 0 ||
		s.effectRanges[0].active ||
		s.effectRanges[0].used ||
		s.effectRanges[0].ns != (txnhistory.Namespace{}) ||
		len(s.effectRanges[0].spans) != 0 ||
		s.numPrimaryRanges != 0 ||
		s.primaryRanges[0].active ||
		s.primaryRanges[0].used ||
		s.primaryRanges[0].incarnation != 0 ||
		len(s.primaryRanges[0].spans) != 0 ||
		len(s.primaryRanges[0].keys) != 0 ||
		s.numTrialPrimaryRanges != 0 ||
		s.trialPrimaryRanges[0].active ||
		s.trialPrimaryRanges[0].hasKeys ||
		s.trialPrimaryRanges[0].incarnation != 0 ||
		s.trialPrimaryRanges[0].firstKey != "" ||
		s.trialPrimaryRanges[0].lastKey != "" ||
		s.trialPrimaryRanges[0].keyStart != 0 ||
		len(s.trialPrimaryRanges[0].keys) != 0 ||
		len(s.plans) != 0 ||
		s.inspectFn == nil {
		t.Fatalf("releaseNativeWaveScratch did not clear all hosted fields cleanly")
	}

	// Oversized discard path must also clear every hosted field plus inspectFn.
	oversized := &nativeWaveScratch{
		pointFlags:          make(map[nativeWavePointKey]uint8, 1),
		primaryState:        make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 1),
		trialPrimary:        make([]nativeWavePrimaryKey, 0, cowNativeFlatCombinerMaxRetainCap+1),
		pendingReencodeDocs: make([]backenddb.NativeWaveRebasedDoc, 0, 1),
		pendingReencodes:    make([]nativeWavePendingReencode, 0, 1),
		combinedEffects:     make([]txnhistory.Effect, 0, 1),
		plans:               make([]backenddb.NativePrimaryBatchCombinable, 0, 1),
	}
	oversized.inspectFn = oversized.inspectPrimaryKey
	oversized.seqFenceUnlocks[0] = func() {}
	oversized.detachedOpenings[0] = &cowReadCut{}
	oversized.accepted[0] = &cowCombinerReq{}
	oversized.combinedCutStorage = cowPreparedCut{consumed: true}
	oversized.effectRanges[0] = nativeWaveEffectRangeNS{active: true, used: true, spans: make([]nativeWaveEffectSpan, 1)}
	oversized.numEffectRanges = 1
	oversized.primaryRanges[0] = nativeWavePrimaryRangeInc{incarnation: 3, active: true, used: true, spans: make([]nativeWavePrimarySpan, 1), keys: make([]string, 1)}
	oversized.numPrimaryRanges = 1
	oversized.trialPrimaryRanges[0] = nativeWaveTrialPrimaryRange{incarnation: 3, active: true, hasKeys: true, keys: make([]string, 1)}
	oversized.numTrialPrimaryRanges = 1
	releaseNativeWaveScratch(oversized)
	if oversized.seqFenceUnlocks[0] != nil ||
		oversized.detachedOpenings[0] != nil ||
		oversized.accepted[0] != nil ||
		oversized.combinedCutStorage.consumed ||
		oversized.pendingReencodeDocs != nil ||
		oversized.pendingReencodes != nil ||
		oversized.numEffectRanges != 0 ||
		oversized.effectRanges[0].active ||
		oversized.effectRanges[0].spans != nil ||
		oversized.numPrimaryRanges != 0 ||
		oversized.primaryRanges[0].active ||
		oversized.primaryRanges[0].spans != nil ||
		oversized.primaryRanges[0].keys != nil ||
		oversized.numTrialPrimaryRanges != 0 ||
		oversized.trialPrimaryRanges[0].active ||
		oversized.trialPrimaryRanges[0].keys != nil ||
		oversized.inspectFn != nil {
		t.Fatalf("oversized releaseNativeWaveScratch did not clear hosted fields")
	}

	// Oversized pendingReencodes cap alone must trigger discard.
	oversizedRe := &nativeWaveScratch{
		pointFlags:       make(map[nativeWavePointKey]uint8, 1),
		primaryState:     make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 1),
		pendingReencodes: make([]nativeWavePendingReencode, 0, cowFlatCombinerMaxGroup+1),
	}
	oversizedRe.inspectFn = oversizedRe.inspectPrimaryKey
	releaseNativeWaveScratch(oversizedRe)
	if oversizedRe.inspectFn != nil || oversizedRe.pendingReencodes != nil {
		t.Fatalf("oversized pendingReencodes did not discard scratch")
	}
}

type stubWaveRebasePlan struct {
	inc          uint64
	key          []byte
	stagedDoc    []byte
	liveDoc      []byte
	rebasedDoc   []byte
	rebasable    bool
	inspectCalls atomic.Int64
	lookupCalls  atomic.Int64
	rebaseCalls  atomic.Int64
	lastBaseDoc  []byte
	onCombine    func(finalDoc func(uint64, []byte) ([]byte, bool))
}

func (p *stubWaveRebasePlan) PrepareNativePublication(backenddb.NativeSemanticState, *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	return backenddb.NativeFinalizedPublication{}, errors.New("stub")
}
func (p *stubWaveRebasePlan) CanCombineNativePrimaryBatch() bool { return true }
func (p *stubWaveRebasePlan) InspectNativePrimaryBatch(_ backenddb.NativeSemanticState, visit func(uint64, []byte) bool) bool {
	p.inspectCalls.Add(1)
	return visit(p.inc, p.key)
}
func (p *stubWaveRebasePlan) PrepareCombinedNativePrimaryBatch(backenddb.NativeSemanticState, *backenddb.Snapshot, []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	return backenddb.NativeFinalizedPublication{}, errors.New("stub stop")
}
func (p *stubWaveRebasePlan) HasRebasablePoints() bool       { return p.rebasable }
func (p *stubWaveRebasePlan) IsRebasableEffect(int) bool     { return p.rebasable }
func (p *stubWaveRebasePlan) IsRebasableDependency(int) bool { return p.rebasable }
func (p *stubWaveRebasePlan) InspectNativePointRebase(_ backenddb.NativeSemanticState, visit func(uint64, []byte, []byte, bool) bool) bool {
	p.inspectCalls.Add(1)
	return visit(p.inc, p.key, p.stagedDoc, p.rebasable)
}
func (p *stubWaveRebasePlan) LookupPrimaryDoc(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ uint64, _, dst []byte) ([]byte, bool, error) {
	p.lookupCalls.Add(1)
	return append(dst[:0], p.liveDoc...), true, nil
}
func (p *stubWaveRebasePlan) RebaseWavePoint(_ uint64, _, workingDoc []byte) ([]byte, bool, error) {
	p.rebaseCalls.Add(1)
	p.lastBaseDoc = append([]byte(nil), workingDoc...)
	return p.rebasedDoc, true, nil
}
func (p *stubWaveRebasePlan) StageWaveRebasedIntent(*backenddb.CommandWALIntent, []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
	return backenddb.CommandWALPayloadBackup{}, false, nil
}
func (p *stubWaveRebasePlan) PrepareCombinedNativePrimaryRebaseBatch(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	_ []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(uint64, []byte) ([]byte, bool),
	_ func(int, int, func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	if p.onCombine != nil {
		p.onCombine(finalDoc)
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("stub stop after step A")
}

func testAppendJournalEffects(t testing.TB, j *txnhistory.History, seq uint64, effects []txnhistory.Effect) {
	t.Helper()
	prep, err := j.PrepareEffects(nil, nil, false, effects)
	if err != nil {
		t.Fatalf("PrepareEffects(seq=%d): %v", seq, err)
	}
	if !j.Install(prep, seq) {
		t.Fatalf("Install(seq=%d) returned false", seq)
	}
}

func TestNativeWaveScratch_InspectRebaseKeyColdSkipAndFailClosed(t *testing.T) {
	const inc = uint64(7)
	primaryNS := txnhistory.Namespace{
		Kind:           txnhistory.CollectionNamespace,
		Collection:     inc,
		Domain:         1,
		Interpretation: 1,
	}
	staged := []byte(`{"balance":11}`)
	live := []byte(`{"balance":20}`)
	rebased := []byte(`{"balance":21}`)

	newScratch := func() *nativeWaveScratch {
		s := acquireNativeWaveScratch()
		t.Cleanup(func() { releaseNativeWaveScratch(s) })
		return s
	}

	t.Run("cold key skips lookup and rebase when curVisibleSeq > startSeq", func(t *testing.T) {
		j, err := txnhistory.New(16, 64<<10, nil)
		if err != nil {
			t.Fatal(err)
		}
		testAppendJournalEffects(t, j, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("other-key")},
		})
		s := newScratch()
		stub := &stubWaveRebasePlan{inc: inc, key: []byte("cold-key"), stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}
		if !s.inspectRebaseKey(stub, nil, nil, j, 2, 1, inc, []byte("cold-key"), staged, true) {
			t.Fatal("expected cold key inspectRebaseKey to accept")
		}
		if stub.lookupCalls.Load() != 0 || stub.rebaseCalls.Load() != 0 {
			t.Fatalf("expected cold key to skip lookup+rebase, got lookup=%d rebase=%d", stub.lookupCalls.Load(), stub.rebaseCalls.Load())
		}
		if len(s.trialWorkingDocs) != 1 || !bytes.Equal(s.trialWorkingDocs[0].doc, staged) || s.trialRebaseNeedsReencode {
			t.Fatalf("unexpected trialWorkingDocs=%+v needsReencode=%v", s.trialWorkingDocs, s.trialRebaseNeedsReencode)
		}
	})

	t.Run("hot point write fails closed to lookup and rebase", func(t *testing.T) {
		j, err := txnhistory.New(16, 64<<10, nil)
		if err != nil {
			t.Fatal(err)
		}
		testAppendJournalEffects(t, j, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("hot-key")},
		})
		s := newScratch()
		stub := &stubWaveRebasePlan{inc: inc, key: []byte("hot-key"), stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}
		if !s.inspectRebaseKey(stub, nil, nil, j, 2, 1, inc, []byte("hot-key"), staged, true) {
			t.Fatal("expected hot key inspectRebaseKey to accept")
		}
		if stub.lookupCalls.Load() != 1 || stub.rebaseCalls.Load() != 1 {
			t.Fatalf("expected hot key to lookup+rebase, got lookup=%d rebase=%d", stub.lookupCalls.Load(), stub.rebaseCalls.Load())
		}
		if len(s.trialWorkingDocs) != 1 || !bytes.Equal(s.trialWorkingDocs[0].doc, rebased) || !s.trialRebaseNeedsReencode {
			t.Fatalf("unexpected trialWorkingDocs=%+v needsReencode=%v", s.trialWorkingDocs, s.trialRebaseNeedsReencode)
		}
	})

	t.Run("range effect fails closed to lookup and rebase", func(t *testing.T) {
		j, err := txnhistory.New(16, 64<<10, nil)
		if err != nil {
			t.Fatal(err)
		}
		testAppendJournalEffects(t, j, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.RangeEffect, Key: []byte("a"), End: []byte("z")},
		})
		s := newScratch()
		stub := &stubWaveRebasePlan{inc: inc, key: []byte("cold-key"), stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}
		if !s.inspectRebaseKey(stub, nil, nil, j, 2, 1, inc, []byte("cold-key"), staged, true) {
			t.Fatal("expected range-covered key inspectRebaseKey to accept")
		}
		if stub.lookupCalls.Load() != 1 || stub.rebaseCalls.Load() != 1 {
			t.Fatalf("expected range effect to fail closed, got lookup=%d rebase=%d", stub.lookupCalls.Load(), stub.rebaseCalls.Load())
		}
	})

	t.Run("barrier effect fails closed to lookup and rebase", func(t *testing.T) {
		j, err := txnhistory.New(16, 64<<10, nil)
		if err != nil {
			t.Fatal(err)
		}
		testAppendJournalEffects(t, j, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.BarrierEffect},
		})
		s := newScratch()
		stub := &stubWaveRebasePlan{inc: inc, key: []byte("cold-key"), stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}
		if !s.inspectRebaseKey(stub, nil, nil, j, 2, 1, inc, []byte("cold-key"), staged, true) {
			t.Fatal("expected barrier-covered key inspectRebaseKey to accept")
		}
		if stub.lookupCalls.Load() != 1 || stub.rebaseCalls.Load() != 1 {
			t.Fatalf("expected barrier effect to fail closed, got lookup=%d rebase=%d", stub.lookupCalls.Load(), stub.rebaseCalls.Load())
		}
	})

	t.Run("floor expired fails closed to lookup and rebase", func(t *testing.T) {
		j, err := txnhistory.New(8, 64<<10, nil)
		if err != nil {
			t.Fatal(err)
		}
		for seq := uint64(2); seq <= 12; seq++ {
			testAppendJournalEffects(t, j, seq, []txnhistory.Effect{
				{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte(fmt.Sprintf("evict-%d", seq))},
			})
		}
		if err := j.Check(1); err == nil {
			t.Fatal("expected journal floor to expire startSeq=1")
		}
		s := newScratch()
		stub := &stubWaveRebasePlan{inc: inc, key: []byte("cold-key"), stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}
		if !s.inspectRebaseKey(stub, nil, nil, j, 12, 1, inc, []byte("cold-key"), staged, true) {
			t.Fatal("expected floor-expired key inspectRebaseKey to accept")
		}
		if stub.lookupCalls.Load() != 1 || stub.rebaseCalls.Load() != 1 {
			t.Fatalf("expected floor expiry to fail closed, got lookup=%d rebase=%d", stub.lookupCalls.Load(), stub.rebaseCalls.Load())
		}
	})

	t.Run("nil journal fails closed to lookup and rebase", func(t *testing.T) {
		s := newScratch()
		stub := &stubWaveRebasePlan{inc: inc, key: []byte("cold-key"), stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}
		if !s.inspectRebaseKey(stub, nil, nil, nil, 2, 1, inc, []byte("cold-key"), staged, true) {
			t.Fatal("expected nil-journal key inspectRebaseKey to accept")
		}
		if stub.lookupCalls.Load() != 1 || stub.rebaseCalls.Load() != 1 {
			t.Fatalf("expected nil journal to fail closed, got lookup=%d rebase=%d", stub.lookupCalls.Load(), stub.rebaseCalls.Load())
		}
	})

	t.Run("merged primaryState rejects non-rebase vs rebase conflicts and chains rebase docs", func(t *testing.T) {
		s := newScratch()
		key := []byte("acct-1")
		pk := nativeWavePrimaryKey{incarnation: inc, key: string(key)}
		stub := &stubWaveRebasePlan{inc: inc, key: key, stagedDoc: staged, liveDoc: live, rebasedDoc: rebased, rebasable: true}

		// Prior non-rebase primary write blocks subsequent rebase.
		s.primaryState[pk] = nativeWavePrimaryState{nonRebase: true}
		if s.inspectRebaseKey(stub, nil, nil, nil, 1, 1, inc, key, staged, true) {
			t.Fatal("expected rebase on prior non-rebase primaryState to be rejected")
		}

		// Prior rebase primary write blocks subsequent non-rebase.
		s.primaryState[pk] = nativeWavePrimaryState{doc: staged, hasDoc: true, nonRebase: false}
		if s.inspectRebaseKey(stub, nil, nil, nil, 1, 1, inc, key, staged, false) {
			t.Fatal("expected non-rebase on prior rebase primaryState to be rejected")
		}

		// Prior rebase primary write chains RebaseWavePoint from cached doc without LookupPrimaryDoc.
		s.memberMuts = 0
		s.trialWorkingDocs = s.trialWorkingDocs[:0]
		stub.lookupCalls.Store(0)
		stub.rebaseCalls.Store(0)
		if !s.inspectRebaseKey(stub, nil, nil, nil, 1, 1, inc, key, staged, true) {
			t.Fatal("expected second rebase on prior rebase primaryState to succeed")
		}
		if stub.lookupCalls.Load() != 0 || stub.rebaseCalls.Load() != 1 || !bytes.Equal(stub.lastBaseDoc, staged) {
			t.Fatalf("expected chained rebase off cached doc, got lookup=%d rebase=%d lastBase=%q", stub.lookupCalls.Load(), stub.rebaseCalls.Load(), stub.lastBaseDoc)
		}
	})
}

func TestNativeWaveFlatCombiner_NamespaceGuardAndMergedConflictFlags(t *testing.T) {
	type memberSpec struct {
		ns        txnhistory.Namespace
		key       []byte
		stagedDoc []byte
		liveDoc   []byte
		rebased   []byte
		rebasable bool
	}
	runWave := func(t *testing.T, members []memberSpec) (stubs []*stubWaveRebasePlan, fallbacks []bool, combinedDocs map[string][]byte) {
		t.Helper()
		db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 0)
		defer func() {
			_ = db.Close()
			_ = backend.Close()
		}()
		c := db.cow
		if err := c.ensureTxnJournal(); err != nil {
			t.Fatal(err)
		}
		// Advance logicalSeq to 2 via a journaled write to an unrelated key so
		// curVisibleSeq (2) > startSeq (1) for every member.
		primaryNS := txnhistory.Namespace{
			Kind:           txnhistory.CollectionNamespace,
			Collection:     7,
			Domain:         1,
			Interpretation: 1,
		}
		testAppendJournalEffects(t, c.journal, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("unrelated")},
		})
		c.writerMu.Lock()
		c.cut.logicalSeq = 2
		// Attach a non-nil NativeSemanticState on the cut so Step A enters the loop.
		oldSem := c.cut.semanticRootSet
		c.cut.semanticRootSet = newTestSemanticState(nil)
		defer func() {
			c.writerMu.Lock()
			c.cut.semanticRootSet = oldSem
			c.writerMu.Unlock()
		}()

		combinedDocs = make(map[string][]byte)
		group := make([]*cowCombinerReq, len(members))
		stubs = make([]*stubWaveRebasePlan, len(members))
		for i, m := range members {
			key := append([]byte(nil), m.key...)
			stub := &stubWaveRebasePlan{
				inc:        m.ns.Collection,
				key:        key,
				stagedDoc:  m.stagedDoc,
				liveDoc:    m.liveDoc,
				rebasedDoc: m.rebased,
				rebasable:  m.rebasable,
				onCombine: func(finalDoc func(uint64, []byte) ([]byte, bool)) {
					if finalDoc != nil {
						for _, mm := range members {
							if doc, ok := finalDoc(mm.ns.Collection, mm.key); ok {
								combinedDocs[string(mm.key)] = append([]byte(nil), doc...)
							}
						}
					}
				},
			}
			stubs[i] = stub
			b := db.NewBatch()
			defer b.Close()
			if err := b.AuthorizeCOWAppend(owner); err != nil {
				c.writerMu.Unlock()
				t.Fatal(err)
			}
			eff := txnhistory.Effect{Namespace: m.ns, Kind: txnhistory.PointEffect, Key: key}
			b.cowState.native = &cowNativeOwner{
				plan: &backenddb.NativePreparedPublication{
					StartSequence: 1,
					Dependencies:  []txnhistory.Dependency{eff},
					Effects:       []txnhistory.Effect{eff},
					Reprepare:     stub,
				},
			}
			req := &cowCombinerReq{
				isNative:  true,
				b:         b,
				nativeReq: &cowNativeCommandWALRequest{intent: &backenddb.CommandWALIntent{}},
				done:      make(chan struct{}, 1),
			}
			group[i] = req
		}
		// executeNativeCOWFlatCombinerGroup expects writerMu held and releases it.
		db.executeNativeCOWFlatCombinerGroup(group)
		fallbacks = make([]bool, len(group))
		for i, r := range group {
			fallbacks[i] = r.fallbackStandalone
		}
		return stubs, fallbacks, combinedDocs
	}

	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 7, Domain: 1, Interpretation: 1}
	nonStandardNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 7, Domain: 2, Interpretation: 1}

	t.Run("standard primaryNS cold key skips lookup+rebase and publishes stagedDoc", func(t *testing.T) {
		staged := []byte(`{"balance":11}`)
		stubs, fallbacks, docs := runWave(t, []memberSpec{
			{ns: primaryNS, key: []byte("cold-k"), stagedDoc: staged, liveDoc: []byte(`{"balance":99}`), rebased: []byte(`{"balance":100}`), rebasable: true},
			{ns: primaryNS, key: []byte("cold-k"), stagedDoc: []byte(`{"balance":12}`), liveDoc: []byte(`{"balance":99}`), rebased: []byte(`{"balance":12}`), rebasable: true},
		})
		if stubs[0].lookupCalls.Load() != 0 || stubs[0].rebaseCalls.Load() != 0 {
			t.Fatalf("member 0 cold key should skip lookup+rebase, got lookup=%d rebase=%d", stubs[0].lookupCalls.Load(), stubs[0].rebaseCalls.Load())
		}
		if !bytes.Equal(stubs[1].lastBaseDoc, staged) {
			t.Fatalf("member 1 should rebase off member 0 stagedDoc=%q, got %q", staged, stubs[1].lastBaseDoc)
		}
		if !bytes.Equal(docs["cold-k"], []byte(`{"balance":12}`)) {
			t.Fatalf("finalDoc(cold-k)=%q, want %q", docs["cold-k"], `{"balance":12}`)
		}
		if !fallbacks[0] || !fallbacks[1] {
			t.Fatalf("expected stub stop-after-step-A fallback, got %v", fallbacks)
		}
	})

	t.Run("non-standard namespace fails closed to lookup+rebase", func(t *testing.T) {
		stubs, _, _ := runWave(t, []memberSpec{
			{ns: nonStandardNS, key: []byte("cold-k"), stagedDoc: []byte(`{"balance":11}`), liveDoc: []byte(`{"balance":50}`), rebased: []byte(`{"balance":51}`), rebasable: true},
			{ns: nonStandardNS, key: []byte("cold-k"), stagedDoc: []byte(`{"balance":12}`), liveDoc: []byte(`{"balance":50}`), rebased: []byte(`{"balance":52}`), rebasable: true},
		})
		if stubs[0].lookupCalls.Load() != 1 || stubs[0].rebaseCalls.Load() != 1 {
			t.Fatalf("non-standard namespace must fail closed to lookup+rebase, got lookup=%d rebase=%d", stubs[0].lookupCalls.Load(), stubs[0].rebaseCalls.Load())
		}
	})

	t.Run("non-rebase write followed by rebase write conflicts under merged pointFlags", func(t *testing.T) {
		stubs, fallbacks, _ := runWave(t, []memberSpec{
			{ns: primaryNS, key: []byte("same-k"), stagedDoc: []byte(`{"balance":10}`), liveDoc: []byte(`{"balance":10}`), rebased: []byte(`{"balance":10}`), rebasable: false},
			{ns: primaryNS, key: []byte("same-k"), stagedDoc: []byte(`{"balance":11}`), liveDoc: []byte(`{"balance":10}`), rebased: []byte(`{"balance":11}`), rebasable: true},
		})
		if !fallbacks[0] || !fallbacks[1] {
			t.Fatalf("expected conflict fallback, got %v", fallbacks)
		}
		if stubs[0].inspectCalls.Load() != 1 || stubs[1].inspectCalls.Load() != 0 {
			t.Fatalf("expected member 0 accepted and member 1 rejected at pointFlags conflict check, got inspect=[%d,%d]", stubs[0].inspectCalls.Load(), stubs[1].inspectCalls.Load())
		}
		if stubs[1].lookupCalls.Load() != 0 || stubs[1].rebaseCalls.Load() != 0 {
			t.Fatalf("conflicting rebase member should be rejected before inspect, got lookup=%d rebase=%d", stubs[1].lookupCalls.Load(), stubs[1].rebaseCalls.Load())
		}
	})

	t.Run("rebase write followed by non-rebase write conflicts under merged pointFlags", func(t *testing.T) {
		stubs, fallbacks, _ := runWave(t, []memberSpec{
			{ns: primaryNS, key: []byte("same-k"), stagedDoc: []byte(`{"balance":11}`), liveDoc: []byte(`{"balance":10}`), rebased: []byte(`{"balance":11}`), rebasable: true},
			{ns: primaryNS, key: []byte("same-k"), stagedDoc: []byte(`{"balance":10}`), liveDoc: []byte(`{"balance":10}`), rebased: []byte(`{"balance":10}`), rebasable: false},
		})
		if !fallbacks[0] || !fallbacks[1] {
			t.Fatalf("expected conflict fallback, got %v", fallbacks)
		}
		if stubs[0].inspectCalls.Load() != 1 || stubs[1].inspectCalls.Load() != 0 {
			t.Fatalf("expected member 0 accepted and member 1 rejected at pointFlags conflict check, got inspect=[%d,%d]", stubs[0].inspectCalls.Load(), stubs[1].inspectCalls.Load())
		}
		if stubs[1].lookupCalls.Load() != 0 || stubs[1].rebaseCalls.Load() != 0 {
			t.Fatalf("conflicting non-rebase member should be rejected before inspect, got lookup=%d rebase=%d", stubs[1].lookupCalls.Load(), stubs[1].rebaseCalls.Load())
		}
	})
}

type w30StubWaveKey struct {
	inc       uint64
	key       []byte
	stagedDoc []byte
	liveDoc   []byte
	rebased   []byte
	rebasable bool
}

type w30StubWavePlan struct {
	keys           []w30StubWaveKey
	rebasableEff   map[int]bool
	rebasableDep   map[int]bool
	hasRebase      bool
	inspectCalls   atomic.Int64
	lookupCalls    atomic.Int64
	rebaseCalls    atomic.Int64
	stageCalls     atomic.Int64
	prepareCalls   atomic.Int64
	onStage        func(intent *backenddb.CommandWALIntent, docs []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error)
	onCombine      func(plans []backenddb.NativePrimaryBatchCombinable, finalDoc func(uint64, []byte) ([]byte, bool))
	lastBaseDocMap map[string][]byte
}

func (p *w30StubWavePlan) PrepareNativePublication(backenddb.NativeSemanticState, *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	return backenddb.NativeFinalizedPublication{}, errors.New("w30 stub")
}
func (p *w30StubWavePlan) CanCombineNativePrimaryBatch() bool { return true }
func (p *w30StubWavePlan) InspectNativePrimaryBatch(_ backenddb.NativeSemanticState, visit func(uint64, []byte) bool) bool {
	p.inspectCalls.Add(1)
	for _, k := range p.keys {
		if !visit(k.inc, k.key) {
			return false
		}
	}
	return true
}
func (p *w30StubWavePlan) PrepareCombinedNativePrimaryBatch(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, plans []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	p.prepareCalls.Add(1)
	if p.onCombine != nil {
		p.onCombine(plans, nil)
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("w30 stub stop after step A")
}
func (p *w30StubWavePlan) HasRebasablePoints() bool { return p.hasRebase }
func (p *w30StubWavePlan) IsRebasableEffect(i int) bool {
	return p.rebasableEff != nil && p.rebasableEff[i]
}
func (p *w30StubWavePlan) IsRebasableDependency(i int) bool {
	return p.rebasableDep != nil && p.rebasableDep[i]
}
func (p *w30StubWavePlan) InspectNativePointRebase(_ backenddb.NativeSemanticState, visit func(uint64, []byte, []byte, bool) bool) bool {
	p.inspectCalls.Add(1)
	for _, k := range p.keys {
		if !visit(k.inc, k.key, k.stagedDoc, k.rebasable) {
			return false
		}
	}
	return true
}
func (p *w30StubWavePlan) LookupPrimaryDoc(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ uint64, key, dst []byte) ([]byte, bool, error) {
	p.lookupCalls.Add(1)
	for _, k := range p.keys {
		if bytes.Equal(k.key, key) {
			return append(dst[:0], k.liveDoc...), true, nil
		}
	}
	return nil, false, nil
}
func (p *w30StubWavePlan) RebaseWavePoint(_ uint64, key, workingDoc []byte) ([]byte, bool, error) {
	p.rebaseCalls.Add(1)
	if p.lastBaseDocMap == nil {
		p.lastBaseDocMap = make(map[string][]byte)
	}
	p.lastBaseDocMap[string(key)] = append([]byte(nil), workingDoc...)
	for _, k := range p.keys {
		if bytes.Equal(k.key, key) {
			return k.rebased, true, nil
		}
	}
	return nil, false, nil
}
func (p *w30StubWavePlan) StageWaveRebasedIntent(intent *backenddb.CommandWALIntent, docs []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
	p.stageCalls.Add(1)
	if p.onStage != nil {
		return p.onStage(intent, docs)
	}
	return backenddb.CommandWALPayloadBackup{}, false, nil
}
func (p *w30StubWavePlan) PrepareCombinedNativePrimaryRebaseBatch(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	plans []backenddb.NativePrimaryBatchCombinable,
	finalDoc func(uint64, []byte) ([]byte, bool),
	_ func(int, int, func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	p.prepareCalls.Add(1)
	if p.onCombine != nil {
		p.onCombine(plans, finalDoc)
	}
	return backenddb.NativeFinalizedPublication{}, errors.New("w30 stub stop after step A")
}

func w30NewTrustedIntent(tb testing.TB, backend *backenddb.DB, size int) *backenddb.CommandWALIntent {
	tb.Helper()
	payload, err := commitlog.EncodeCollectionUpdateBatchByIDPayload("w30", []commitlog.CollectionDocument{
		{ID: []byte("id"), Document: bytes.Repeat([]byte("a"), size)},
	})
	if err != nil {
		tb.Fatal(err)
	}
	intent, err := backend.NewTrustedCommandWALIntent(
		commitlog.CommandKindCollectionUpdateBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionUpdateBatchByIDV1,
		payload,
	)
	if err != nil {
		tb.Fatal(err)
	}
	return intent
}

func w30OpenWaveFixture(t testing.TB) (*DB, *backenddb.DB, *transactionowner.Owner, func()) {
	t.Helper()
	db, backend, owner := openCOWCombinerFixture(t, "", true, backenddb.DurabilityWALOnRelaxed, 4, 0)
	c := db.cow
	if err := c.ensureTxnJournal(); err != nil {
		_ = db.Close()
		_ = backend.Close()
		t.Fatal(err)
	}
	c.waveWorkersEnabled = true
	cleanup := func() {
		_ = db.Close()
		_ = backend.Close()
	}
	return db, backend, owner, cleanup
}

func w30MakeReq(
	tb testing.TB,
	db *DB,
	owner *transactionowner.Owner,
	startSeq uint64,
	deps []txnhistory.Dependency,
	effs []txnhistory.Effect,
	stub *w30StubWavePlan,
	intent *backenddb.CommandWALIntent,
) *cowCombinerReq {
	tb.Helper()
	b := db.NewBatch()
	tb.Cleanup(func() { _ = b.Close() })
	if err := b.AuthorizeCOWAppend(owner); err != nil {
		tb.Fatal(err)
	}
	b.cowState.native = &cowNativeOwner{
		plan: &backenddb.NativePreparedPublication{
			StartSequence: startSeq,
			Dependencies:  deps,
			Effects:       effs,
			Reprepare:     stub,
		},
	}
	return &cowCombinerReq{
		isNative:  true,
		b:         b,
		nativeReq: &cowNativeCommandWALRequest{intent: intent},
		done:      make(chan struct{}, 1),
	}
}

func TestNativeWaveFlatCombiner_ParallelReencodeAndErrorRestore(t *testing.T) {
	primaryNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 7, Domain: 1, Interpretation: 1}
	makeRebasedMember := func(tb testing.TB, db *DB, backend *backenddb.DB, owner *transactionowner.Owner, key []byte, staged, live, rebased []byte, origSize int, onStage func(*backenddb.CommandWALIntent, []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error)) (*cowCombinerReq, *w30StubWavePlan, *backenddb.CommandWALIntent) {
		eff := txnhistory.Effect{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: key}
		stub := &w30StubWavePlan{
			keys:         []w30StubWaveKey{{inc: 7, key: key, stagedDoc: staged, liveDoc: live, rebased: rebased, rebasable: true}},
			rebasableEff: map[int]bool{0: true},
			rebasableDep: map[int]bool{0: true},
			hasRebase:    true,
			onStage:      onStage,
		}
		intent := w30NewTrustedIntent(tb, backend, origSize)
		req := w30MakeReq(tb, db, owner, 1, []txnhistory.Dependency{eff}, []txnhistory.Effect{eff}, stub, intent)
		return req, stub, intent
	}

	t.Run("parallel StageWaveRebasedIntent across wave workers", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			t.Skip("requires GOMAXPROCS >= 2 to verify parallel StageWaveRebasedIntent")
		}
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		c := db.cow
		testAppendJournalEffects(t, c.journal, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("hot-par")},
		})

		var entered atomic.Int64
		var maxInFlight atomic.Int64
		var inFlight atomic.Int64
		bothArrived := make(chan struct{})
		barrierStage := func(intent *backenddb.CommandWALIntent, _ []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			if entered.Add(1) == 2 {
				close(bothArrived)
			}
			select {
			case <-bothArrived:
			case <-time.After(2 * time.Second):
				return backenddb.CommandWALPayloadBackup{}, false, errors.New("StageWaveRebasedIntent did not run in parallel")
			}
			bk, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(bytes.Repeat([]byte("r"), 128))
			if err != nil {
				return backenddb.CommandWALPayloadBackup{}, false, err
			}
			return bk, true, nil
		}

		r0, s0, i0 := makeRebasedMember(t, db, backend, owner, []byte("hot-par"), []byte("s0"), []byte("l0"), []byte("r0"), 32, barrierStage)
		r1, s1, i1 := makeRebasedMember(t, db, backend, owner, []byte("hot-par"), []byte("s1"), []byte("l1"), []byte("r1"), 40, barrierStage)
		want0, want1 := i0.PayloadBytes(), i1.PayloadBytes()

		c.writerMu.Lock()
		c.cut.logicalSeq = 2
		oldSem := c.cut.semanticRootSet
		c.cut.semanticRootSet = newTestSemanticState(nil)
		defer func() {
			c.writerMu.Lock()
			c.cut.semanticRootSet = oldSem
			c.writerMu.Unlock()
		}()
		db.executeNativeCOWFlatCombinerGroup([]*cowCombinerReq{r0, r1})

		if s0.stageCalls.Load() != 1 || s1.stageCalls.Load() != 1 {
			t.Fatalf("expected both members to call StageWaveRebasedIntent once, got [%d,%d]", s0.stageCalls.Load(), s1.stageCalls.Load())
		}
		if maxInFlight.Load() < 2 {
			t.Fatalf("expected concurrent StageWaveRebasedIntent execution (maxInFlight>=2), got %d", maxInFlight.Load())
		}
		// Stub stops at Step B -> restoreRebasedBackups must restore original payloads.
		if i0.PayloadBytes() != want0 || i1.PayloadBytes() != want1 {
			t.Fatalf("expected payloads restored to [%d,%d], got [%d,%d]", want0, want1, i0.PayloadBytes(), i1.PayloadBytes())
		}
	})

	t.Run("member 1 error restores member 0 and member 2 backups with exact nativeFallbacks count", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		c := db.cow
		testAppendJournalEffects(t, c.journal, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("hot-err")},
		})

		const orig0, orig1, orig2 = 33, 44, 55
		okStage := func(newSize int) func(*backenddb.CommandWALIntent, []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
			return func(intent *backenddb.CommandWALIntent, _ []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
				bk, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(bytes.Repeat([]byte("z"), newSize))
				if err != nil {
					return backenddb.CommandWALPayloadBackup{}, false, err
				}
				return bk, true, nil
			}
		}
		errStage := func(*backenddb.CommandWALIntent, []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
			return backenddb.CommandWALPayloadBackup{}, false, errors.New("injected re-encode failure")
		}

		r0, s0, i0 := makeRebasedMember(t, db, backend, owner, []byte("hot-err"), []byte("s0"), []byte("l0"), []byte("r0"), orig0, okStage(111))
		r1, s1, i1 := makeRebasedMember(t, db, backend, owner, []byte("hot-err"), []byte("s1"), []byte("l1"), []byte("r1"), orig1, errStage)
		r2, s2, i2 := makeRebasedMember(t, db, backend, owner, []byte("hot-err"), []byte("s2"), []byte("l2"), []byte("r2"), orig2, okStage(222))
		want0, want1, want2 := i0.PayloadBytes(), i1.PayloadBytes(), i2.PayloadBytes()

		// Include one skipped member (invalid nil plan) to verify no double-counting.
		badBatch := db.NewBatch()
		defer badBatch.Close()
		if err := badBatch.AuthorizeCOWAppend(owner); err != nil {
			t.Fatal(err)
		}
		rSkip := &cowCombinerReq{isNative: true, b: badBatch, done: make(chan struct{}, 1)}

		c.writerMu.Lock()
		c.cut.logicalSeq = 2
		oldSem := c.cut.semanticRootSet
		c.cut.semanticRootSet = newTestSemanticState(nil)
		defer func() {
			c.writerMu.Lock()
			c.cut.semanticRootSet = oldSem
			c.writerMu.Unlock()
		}()
		beforeFB := db.cowCombiner.nativeFallbacks.Load()
		group := []*cowCombinerReq{r0, rSkip, r1, r2}
		db.executeNativeCOWFlatCombinerGroup(group)
		afterFB := db.cowCombiner.nativeFallbacks.Load()

		if s0.stageCalls.Load() != 1 || s1.stageCalls.Load() != 1 || s2.stageCalls.Load() != 1 {
			t.Fatalf("expected all 3 accepted members to run StageWaveRebasedIntent, got [%d,%d,%d]", s0.stageCalls.Load(), s1.stageCalls.Load(), s2.stageCalls.Load())
		}
		if s0.prepareCalls.Load() != 0 || s1.prepareCalls.Load() != 0 || s2.prepareCalls.Load() != 0 {
			t.Fatalf("expected pre-LSN fallback before Step B prepare, got [%d,%d,%d]", s0.prepareCalls.Load(), s1.prepareCalls.Load(), s2.prepareCalls.Load())
		}
		if i0.PayloadBytes() != want0 || i1.PayloadBytes() != want1 || i2.PayloadBytes() != want2 {
			t.Fatalf("expected all intents restored to [%d,%d,%d], got [%d,%d,%d]", want0, want1, want2, i0.PayloadBytes(), i1.PayloadBytes(), i2.PayloadBytes())
		}
		if i0.AssignedLSN() != 0 || i1.AssignedLSN() != 0 || i2.AssignedLSN() != 0 {
			t.Fatalf("expected zero assigned LSNs on pre-LSN fallback")
		}
		for idx, r := range group {
			if !r.fallbackStandalone {
				t.Fatalf("group[%d].fallbackStandalone = false, want true", idx)
			}
		}
		if gotDelta := afterFB - beforeFB; gotDelta != uint64(len(group)) {
			t.Fatalf("nativeFallbacks delta = %d, want exactly %d (no double-count)", gotDelta, len(group))
		}
	})

	t.Run("acceptedCount < 2 runs zero re-encodes and leaves intent untouched", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		c := db.cow
		testAppendJournalEffects(t, c.journal, 2, []txnhistory.Effect{
			{Namespace: primaryNS, Kind: txnhistory.PointEffect, Key: []byte("hot-one")},
		})

		r0, s0, i0 := makeRebasedMember(t, db, backend, owner, []byte("hot-one"), []byte("s0"), []byte("l0"), []byte("r0"), 37, func(intent *backenddb.CommandWALIntent, _ []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
			t.Errorf("StageWaveRebasedIntent must not be called when acceptedCount < 2")
			bk, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(bytes.Repeat([]byte("x"), 99))
			return bk, err == nil, err
		})
		want0 := i0.PayloadBytes()

		c.writerMu.Lock()
		c.cut.logicalSeq = 2
		oldSem := c.cut.semanticRootSet
		c.cut.semanticRootSet = newTestSemanticState(nil)
		defer func() {
			c.writerMu.Lock()
			c.cut.semanticRootSet = oldSem
			c.writerMu.Unlock()
		}()
		beforeFB := db.cowCombiner.nativeFallbacks.Load()
		db.executeNativeCOWFlatCombinerGroup([]*cowCombinerReq{r0})
		afterFB := db.cowCombiner.nativeFallbacks.Load()

		if s0.stageCalls.Load() != 0 {
			t.Fatalf("expected 0 StageWaveRebasedIntent calls, got %d", s0.stageCalls.Load())
		}
		if i0.PayloadBytes() != want0 {
			t.Fatalf("expected intent payload unchanged (%d), got %d", want0, i0.PayloadBytes())
		}
		if got := afterFB - beforeFB; got != 1 {
			t.Fatalf("nativeFallbacks delta = %d, want 1", got)
		}
	})
}

func TestNativeWaveFlatCombiner_DisjointRangeFastPathAndMaterialization(t *testing.T) {
	acctNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	xferNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 2, Domain: 1, Interpretation: 1}

	makeRangeEffects := func(ns txnhistory.Namespace, start, count int) []txnhistory.Effect {
		effs := make([]txnhistory.Effect, count)
		for i := 0; i < count; i++ {
			effs[i] = txnhistory.Effect{
				Namespace: ns,
				Kind:      txnhistory.PointEffect,
				Key:       []byte(fmt.Sprintf("k%06d", start+i)),
			}
		}
		return effs
	}
	makeRangeKeys := func(inc uint64, start, count int) []w30StubWaveKey {
		keys := make([]w30StubWaveKey, count)
		for i := 0; i < count; i++ {
			keys[i] = w30StubWaveKey{
				inc:       inc,
				key:       []byte(fmt.Sprintf("k%06d", start+i)),
				stagedDoc: []byte("v"),
				rebasable: false,
			}
		}
		return keys
	}

	runGroup := func(t *testing.T, seq uint64, reqs []*cowCombinerReq) {
		t.Helper()
		db := reqs[0].b.db
		c := db.cow
		c.writerMu.Lock()
		c.cut.logicalSeq = seq
		oldSem := c.cut.semanticRootSet
		c.cut.semanticRootSet = newTestSemanticState(nil)
		defer func() {
			c.writerMu.Lock()
			c.cut.semanticRootSet = oldSem
			c.writerMu.Unlock()
		}()
		db.executeNativeCOWFlatCombinerGroup(reqs)
	}

	t.Run("4 disjoint sorted non-rebasable members pass Step A and emit all effects once", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()

		// Prime a clean scratch instance in pool to inspect post-release hygiene indirectly
		// and verify end-to-end acceptance of all 4 members.
		var combinedCount int
		reqs := make([]*cowCombinerReq, 4)
		stubs := make([]*w30StubWavePlan, 4)
		for i := 0; i < 4; i++ {
			effs := makeRangeEffects(xferNS, i*16, 16)
			stub := &w30StubWavePlan{
				keys: makeRangeKeys(xferNS.Collection, i*16, 16),
				onCombine: func(plans []backenddb.NativePrimaryBatchCombinable, _ func(uint64, []byte) ([]byte, bool)) {
					combinedCount = len(plans)
				},
			}
			stubs[i] = stub
			reqs[i] = w30MakeReq(t, db, owner, 1, nil, effs, stub, w30NewTrustedIntent(t, backend, 16))
		}
		runGroup(t, 1, reqs)
		if combinedCount != 4 {
			t.Fatalf("expected all 4 disjoint members combined, got %d", combinedCount)
		}
		for i, s := range stubs {
			if s.inspectCalls.Load() != 1 {
				t.Fatalf("member %d inspectCalls = %d, want 1", i, s.inspectCalls.Load())
			}
		}
	})

	t.Run("overlapping range materializes and detects exact conflict", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		s0 := &w30StubWavePlan{keys: makeRangeKeys(xferNS.Collection, 0, 16)}
		s1 := &w30StubWavePlan{keys: makeRangeKeys(xferNS.Collection, 15, 16)} // overlaps k000015
		r0 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 0, 16), s0, w30NewTrustedIntent(t, backend, 16))
		r1 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 15, 16), s1, w30NewTrustedIntent(t, backend, 16))
		runGroup(t, 1, []*cowCombinerReq{r0, r1})
		if s0.inspectCalls.Load() != 1 || s1.inspectCalls.Load() != 0 {
			t.Fatalf("expected overlap rejected at pointFlags check, got inspect=[%d,%d]", s0.inspectCalls.Load(), s1.inspectCalls.Load())
		}
		if s0.prepareCalls.Load() != 0 || s1.prepareCalls.Load() != 0 {
			t.Fatalf("expected acceptedCount < 2 fallback before Step B")
		}
	})

	t.Run("later member read dep materializes and detects conflict", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		s0 := &w30StubWavePlan{keys: makeRangeKeys(xferNS.Collection, 0, 16)}
		s1 := &w30StubWavePlan{keys: makeRangeKeys(xferNS.Collection, 100, 4)}
		dep1 := []txnhistory.Dependency{{Namespace: xferNS, Kind: txnhistory.PointEffect, Key: []byte("k000005")}}
		r0 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 0, 16), s0, w30NewTrustedIntent(t, backend, 16))
		r1 := w30MakeReq(t, db, owner, 1, dep1, makeRangeEffects(xferNS, 100, 4), s1, w30NewTrustedIntent(t, backend, 16))
		runGroup(t, 1, []*cowCombinerReq{r0, r1})
		if s0.inspectCalls.Load() != 1 || s1.inspectCalls.Load() != 0 {
			t.Fatalf("expected read-dep conflict rejected at pointFlags check, got inspect=[%d,%d]", s0.inspectCalls.Load(), s1.inspectCalls.Load())
		}
	})

	t.Run("intra-member duplicate or unsorted keys fail closed to map path", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		dupEffs := []txnhistory.Effect{
			{Namespace: xferNS, Kind: txnhistory.PointEffect, Key: []byte("k000001")},
			{Namespace: xferNS, Kind: txnhistory.PointEffect, Key: []byte("k000001")},
		}
		dupKeys := []w30StubWaveKey{
			{inc: xferNS.Collection, key: []byte("k000001"), stagedDoc: []byte("v")},
			{inc: xferNS.Collection, key: []byte("k000001"), stagedDoc: []byte("v")},
		}
		unsortedEffs := []txnhistory.Effect{
			{Namespace: xferNS, Kind: txnhistory.PointEffect, Key: []byte("k000005")},
			{Namespace: xferNS, Kind: txnhistory.PointEffect, Key: []byte("k000003")},
		}
		unsortedKeys := []w30StubWaveKey{
			{inc: xferNS.Collection, key: []byte("k000005"), stagedDoc: []byte("v")},
			{inc: xferNS.Collection, key: []byte("k000003"), stagedDoc: []byte("v")},
		}
		s0 := &w30StubWavePlan{keys: dupKeys}
		s1 := &w30StubWavePlan{keys: []w30StubWaveKey{{inc: xferNS.Collection, key: []byte("k000001"), stagedDoc: []byte("v")}}}
		r0 := w30MakeReq(t, db, owner, 1, nil, dupEffs, s0, w30NewTrustedIntent(t, backend, 16))
		r1 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 1, 1), s1, w30NewTrustedIntent(t, backend, 16))
		runGroup(t, 1, []*cowCombinerReq{r0, r1})
		if s0.inspectCalls.Load() != 1 || s1.inspectCalls.Load() != 0 {
			t.Fatalf("dup member should conflict with member 1 on k000001, got inspect=[%d,%d]", s0.inspectCalls.Load(), s1.inspectCalls.Load())
		}

		s2 := &w30StubWavePlan{keys: unsortedKeys}
		s3 := &w30StubWavePlan{keys: []w30StubWaveKey{{inc: xferNS.Collection, key: []byte("k000003"), stagedDoc: []byte("v")}}}
		r2 := w30MakeReq(t, db, owner, 1, nil, unsortedEffs, s2, w30NewTrustedIntent(t, backend, 16))
		r3 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 3, 1), s3, w30NewTrustedIntent(t, backend, 16))
		runGroup(t, 1, []*cowCombinerReq{r2, r3})
		if s2.inspectCalls.Load() != 1 || s3.inspectCalls.Load() != 0 {
			t.Fatalf("unsorted member should conflict with member 1 on k000003, got inspect=[%d,%d]", s2.inspectCalls.Load(), s3.inspectCalls.Load())
		}
	})

	t.Run("divergent primary key outside plan.Effects still conflicts via primaryRanges", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		// plan.Effects are strictly disjoint, but InspectNativePrimaryBatch emits overlapping "shared-pk".
		s0 := &w30StubWavePlan{keys: []w30StubWaveKey{
			{inc: xferNS.Collection, key: []byte("e00"), stagedDoc: []byte("v")},
			{inc: xferNS.Collection, key: []byte("shared-pk"), stagedDoc: []byte("v")},
		}}
		s1 := &w30StubWavePlan{keys: []w30StubWaveKey{
			{inc: xferNS.Collection, key: []byte("e10"), stagedDoc: []byte("v")},
			{inc: xferNS.Collection, key: []byte("shared-pk"), stagedDoc: []byte("v")},
		}}
		var combined int
		s0.onCombine = func(plans []backenddb.NativePrimaryBatchCombinable, _ func(uint64, []byte) ([]byte, bool)) {
			combined = len(plans)
		}
		r0 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 0, 4), s0, w30NewTrustedIntent(t, backend, 16))
		r1 := w30MakeReq(t, db, owner, 1, nil, makeRangeEffects(xferNS, 10, 4), s1, w30NewTrustedIntent(t, backend, 16))
		runGroup(t, 1, []*cowCombinerReq{r0, r1})
		if combined != 0 {
			t.Fatalf("expected divergent overlapping primary key to prevent combine, got combined=%d", combined)
		}
		if s0.inspectCalls.Load() != 1 || s1.inspectCalls.Load() != 1 {
			t.Fatalf("expected both members to reach inspect before primary conflict rejection, got [%d,%d]", s0.inspectCalls.Load(), s1.inspectCalls.Load())
		}
	})

	t.Run("mixed rebasable hot keys plus disjoint non-rebasable appends succeeds", func(t *testing.T) {
		db, backend, owner, cleanup := w30OpenWaveFixture(t)
		defer cleanup()
		c := db.cow
		testAppendJournalEffects(t, c.journal, 2, []txnhistory.Effect{
			{Namespace: acctNS, Kind: txnhistory.PointEffect, Key: []byte("acct-hot")},
		})

		var combined int
		var finalHot []byte
		reqs := make([]*cowCombinerReq, 4)
		for i := 0; i < 4; i++ {
			hotKey := []byte("acct-hot")
			hotEff := txnhistory.Effect{Namespace: acctNS, Kind: txnhistory.PointEffect, Key: hotKey}
			xferEffs := makeRangeEffects(xferNS, i*32, 32)
			effs := append([]txnhistory.Effect{hotEff}, xferEffs...)
			keys := append(
				[]w30StubWaveKey{{
					inc:       acctNS.Collection,
					key:       hotKey,
					stagedDoc: []byte(fmt.Sprintf("s%d", i)),
					liveDoc:   []byte("live"),
					rebased:   []byte(fmt.Sprintf("reb%d", i)),
					rebasable: true,
				}},
				makeRangeKeys(xferNS.Collection, i*32, 32)...,
			)
			stub := &w30StubWavePlan{
				keys:         keys,
				rebasableEff: map[int]bool{0: true},
				rebasableDep: map[int]bool{0: true},
				hasRebase:    true,
				onStage: func(intent *backenddb.CommandWALIntent, _ []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
					bk, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(bytes.Repeat([]byte("m"), 96))
					return bk, err == nil, err
				},
				onCombine: func(plans []backenddb.NativePrimaryBatchCombinable, finalDoc func(uint64, []byte) ([]byte, bool)) {
					combined = len(plans)
					if doc, ok := finalDoc(acctNS.Collection, hotKey); ok {
						finalHot = append([]byte(nil), doc...)
					}
				},
			}
			reqs[i] = w30MakeReq(t, db, owner, 1, []txnhistory.Dependency{hotEff}, effs, stub, w30NewTrustedIntent(t, backend, 48))
		}
		runGroup(t, 2, reqs)
		if combined != 4 {
			t.Fatalf("expected all 4 mixed members combined, got %d", combined)
		}
		if !bytes.Equal(finalHot, []byte("reb3")) {
			t.Fatalf("finalDoc(acct-hot) = %q, want %q", finalHot, "reb3")
		}
	})

	t.Run("scratch trackers leave pointFlags and primaryState empty until materialization", func(t *testing.T) {
		s := acquireNativeWaveScratch()
		defer releaseNativeWaveScratch(s)
		// Member 0: strictly ascending non-rebasable primary keys.
		for i := 0; i < 4; i++ {
			if !s.inspectPrimaryKey(xferNS.Collection, []byte(fmt.Sprintf("k%02d", i))) {
				t.Fatalf("member 0 key %d unexpectedly rejected", i)
			}
		}
		if len(s.trialPrimary) != 0 || len(s.primaryState) != 0 {
			t.Fatalf("expected disjoint member 0 to bypass trialPrimary/primaryState, got trial=%d map=%d", len(s.trialPrimary), len(s.primaryState))
		}
		s.commitTrialPrimaryRanges()
		if s.numPrimaryRanges != 1 || !s.primaryRanges[0].active || len(s.primaryState) != 0 {
			t.Fatalf("expected active primaryRanges[0] with empty primaryState, got num=%d active=%v map=%d", s.numPrimaryRanges, s.primaryRanges[0].active, len(s.primaryState))
		}
		// Member 1: disjoint range stays in primaryRanges.
		s.memberMuts = 0
		for i := 10; i < 14; i++ {
			if !s.inspectPrimaryKey(xferNS.Collection, []byte(fmt.Sprintf("k%02d", i))) {
				t.Fatalf("member 1 key %d unexpectedly rejected", i)
			}
		}
		s.commitTrialPrimaryRanges()
		if !s.primaryRanges[0].active || len(s.primaryState) != 0 || len(s.primaryRanges[0].spans) != 2 {
			t.Fatalf("expected 2 active primary spans and empty primaryState, got active=%v spans=%d map=%d", s.primaryRanges[0].active, len(s.primaryRanges[0].spans), len(s.primaryState))
		}
		// Member 2: overlapping key materializes primaryRanges[0] and rejects conflict.
		s.memberMuts = 0
		if s.inspectPrimaryKey(xferNS.Collection, []byte("k02")) {
			t.Fatal("expected overlapping key k02 to be rejected")
		}
		s.rollbackTrialPrimaryRanges()
		if s.primaryRanges[0].active || len(s.primaryState) != 8 {
			t.Fatalf("expected materialized primaryState with 8 keys, got active=%v map=%d", s.primaryRanges[0].active, len(s.primaryState))
		}
		// Effect range materialization populates pointFlags with Write|NonRebaseWrite.
		effs := makeRangeEffects(xferNS, 0, 4)
		s.effectRanges[0] = nativeWaveEffectRangeNS{
			ns:     xferNS,
			active: true,
			used:   true,
			spans:  []nativeWaveEffectSpan{{minKey: "k000000", maxKey: "k000003", effs: effs}},
		}
		s.numEffectRanges = 1
		s.materializeEffectRangeNS(0)
		if s.effectRanges[0].active || len(s.pointFlags) != 4 {
			t.Fatalf("expected materialized pointFlags with 4 keys, got active=%v map=%d", s.effectRanges[0].active, len(s.pointFlags))
		}
		for _, eff := range effs {
			k := nativeWavePointKey{ns: xferNS, key: string(eff.Key)}
			want := nativeWavePointWrite | nativeWavePointNonRebaseWrite
			if s.pointFlags[k] != want {
				t.Fatalf("pointFlags[%q] = %#x, want %#x", eff.Key, s.pointFlags[k], want)
			}
		}
	})
}

func BenchmarkNativeWaveFlatCombiner_MixedRebaseAndAppend(b *testing.B) {
	acctNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	xferNS := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 2, Domain: 1, Interpretation: 1}
	const (
		numMembers    = 8
		appendsPerMem = 256
	)

	db, backend, owner := openCOWCombinerFixture(b, "", true, backenddb.DurabilityWALOnRelaxed, 4, 0)
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()
	c := db.cow
	if err := c.ensureTxnJournal(); err != nil {
		b.Fatal(err)
	}
	c.waveWorkersEnabled = true
	testAppendJournalEffects(b, c.journal, 2, []txnhistory.Effect{
		{Namespace: acctNS, Kind: txnhistory.PointEffect, Key: []byte("acct-0")},
		{Namespace: acctNS, Kind: txnhistory.PointEffect, Key: []byte("acct-1")},
	})
	oldSem := c.cut.semanticRootSet
	c.cut.semanticRootSet = newTestSemanticState(nil)
	c.cut.logicalSeq = 2
	defer func() {
		c.writerMu.Lock()
		c.cut.semanticRootSet = oldSem
		c.writerMu.Unlock()
	}()

	// Precompute a realistic re-encoded payload once outside the loop so the
	// benchmark measures leader dispatch + CRC/backup + Step A/B overhead cleanly.
	hotKeys := [][]byte{[]byte("acct-0"), []byte("acct-1")}
	rebasedPayload := bytes.Repeat([]byte("R"), 512)
	origPayload := bytes.Repeat([]byte("O"), 512)

	group := make([]*cowCombinerReq, numMembers)
	intents := make([]*backenddb.CommandWALIntent, numMembers)
	for m := 0; m < numMembers; m++ {
		effs := make([]txnhistory.Effect, 0, len(hotKeys)+appendsPerMem)
		deps := make([]txnhistory.Dependency, 0, len(hotKeys))
		keys := make([]w30StubWaveKey, 0, len(hotKeys)+appendsPerMem)
		rebEff := make(map[int]bool, len(hotKeys))
		rebDep := make(map[int]bool, len(hotKeys))
		for hi, hk := range hotKeys {
			eff := txnhistory.Effect{Namespace: acctNS, Kind: txnhistory.PointEffect, Key: hk}
			deps = append(deps, eff)
			effs = append(effs, eff)
			rebEff[hi] = true
			rebDep[hi] = true
			keys = append(keys, w30StubWaveKey{
				inc:       acctNS.Collection,
				key:       hk,
				stagedDoc: origPayload[:64],
				liveDoc:   origPayload[:64],
				rebased:   rebasedPayload[:64],
				rebasable: true,
			})
		}
		base := m * appendsPerMem
		for j := 0; j < appendsPerMem; j++ {
			k := []byte(fmt.Sprintf("xfer-%08d", base+j))
			effs = append(effs, txnhistory.Effect{Namespace: xferNS, Kind: txnhistory.PointEffect, Key: k})
			keys = append(keys, w30StubWaveKey{
				inc:       xferNS.Collection,
				key:       k,
				stagedDoc: origPayload[:64],
				rebasable: false,
			})
		}
		stub := &w30StubWavePlan{
			keys:         keys,
			rebasableEff: rebEff,
			rebasableDep: rebDep,
			hasRebase:    true,
			onStage: func(intent *backenddb.CommandWALIntent, _ []backenddb.NativeWaveRebasedDoc) (backenddb.CommandWALPayloadBackup, bool, error) {
				// Simulate ~30us WAL payload re-encode + CRC work per rebased member.
				var acc uint64
				for i := 0; i < 4000; i++ {
					acc += uint64(i) * 2654435761
				}
				_ = acc
				bk, err := intent.ReplaceTrustedPayloadAndPrecomputeCRC(rebasedPayload)
				return bk, err == nil, err
			},
		}
		intents[m] = w30NewTrustedIntent(b, backend, len(origPayload))
		group[m] = w30MakeReq(b, db, owner, 1, deps, effs, stub, intents[m])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for m := 0; m < numMembers; m++ {
			select {
			case <-group[m].done:
			default:
			}
			group[m].fallbackStandalone = false
			group[m].err = nil
		}
		c.writerMu.Lock()
		db.executeNativeCOWFlatCombinerGroup(group)
	}
}
