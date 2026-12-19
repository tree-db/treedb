package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

func disableLeafGenerationPackRebaseForTest(t testing.TB) {
	t.Helper()
	prev := leafGenerationPackDisableRebaseForTest.Swap(true)
	t.Cleanup(func() {
		leafGenerationPackDisableRebaseForTest.Store(prev)
	})
}

func openLeafPackRebaseTestDB(t *testing.T, dir string, encrypted bool) (*DB, *rewriteWriter) {
	t.Helper()
	opts := leafGenerationPackPublicationTestOptions(dir)
	if encrypted {
		opts.EncryptionKeyRing = newTestEncryptionKeyRing(t, 1, 0x54)
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(encrypted=%v): %v", encrypted, err)
	}
	leafLog := newRewriteWriter(LeafLogDirPath(dir), 0, 0, 0, nil)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	if encrypted {
		leafLog.cipher = d.frameCipher
	}
	d.SetLeafPageLog(leafLog)
	return d, leafLog
}

func verifyLeafPackRebaseMapAndCollections(t *testing.T, d *DB, expectedUser map[string][]byte, colDescKeys [][]byte, expectedCols []map[string][]byte) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() {
		if err := snap.Close(); err != nil {
			t.Fatalf("snap.Close: %v", err)
		}
	}()

	// Verify exact user-root map equivalence (forward + count).
	userIt := tree.New(snap.idx.pager, &snap.reader, snap.state.RootPageID).Iterator(nil, nil)
	gotUserCount := 0
	for userIt.Valid() {
		k := string(userIt.KeyCopy(nil))
		v := userIt.ValueCopy(nil)
		want, ok := expectedUser[k]
		if !ok {
			_ = userIt.Close()
			t.Fatalf("unexpected user key %q present", k)
		}
		if !bytes.Equal(v, want) {
			_ = userIt.Close()
			t.Fatalf("user key %q value mismatch: got len=%d want len=%d", k, len(v), len(want))
		}
		gotUserCount++
		userIt.Next()
	}
	if err := userIt.Error(); err != nil {
		_ = userIt.Close()
		t.Fatalf("user iterator error: %v", err)
	}
	if err := userIt.Close(); err != nil {
		t.Fatalf("user iterator close: %v", err)
	}
	if gotUserCount != len(expectedUser) {
		t.Fatalf("user key count=%d want=%d", gotUserCount, len(expectedUser))
	}

	// Verify exact collection-root map equivalence for every collection descriptor.
	sysTree := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID)
	for ci, descKey := range colDescKeys {
		rawDesc, err := sysTree.Get(descKey)
		if err != nil || len(rawDesc) != 8 {
			t.Fatalf("read collection descriptor %q: len=%d err=%v", descKey, len(rawDesc), err)
		}
		rootIDs, err := decodeCollectionRootDescriptorRootIDs(descKey, rawDesc, false)
		if err != nil || len(rootIDs) != 1 {
			t.Fatalf("decode collection descriptor %q: rootIDs=%v err=%v", descKey, rootIDs, err)
		}
		colIt := tree.New(snap.idx.pager, &snap.reader, rootIDs[0]).Iterator(nil, nil)
		gotColCount := 0
		for colIt.Valid() {
			k := string(colIt.KeyCopy(nil))
			v := colIt.ValueCopy(nil)
			want, ok := expectedCols[ci][k]
			if !ok {
				_ = colIt.Close()
				t.Fatalf("collection %d unexpected key %q", ci, k)
			}
			if !bytes.Equal(v, want) {
				_ = colIt.Close()
				t.Fatalf("collection %d key %q value mismatch", ci, k)
			}
			gotColCount++
			colIt.Next()
		}
		if err := colIt.Error(); err != nil {
			_ = colIt.Close()
			t.Fatalf("collection %d iterator error: %v", ci, err)
		}
		if err := colIt.Close(); err != nil {
			t.Fatalf("collection %d iterator close: %v", ci, err)
		}
		if gotColCount != len(expectedCols[ci]) {
			t.Fatalf("collection %d key count=%d want=%d", ci, gotColCount, len(expectedCols[ci]))
		}
	}
}

func TestLeafGenerationPack_ConvergesUnderContinuousWrites(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plain"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, leafLog := openLeafPackRebaseTestDB(t, dir, encrypted)
			if noPackPromotion() {
				verifyRebaseRefusal(t, d, leafLog, encrypted, 2400)
				return
			}
			expectedUser := make(map[string][]byte)
			colDescKeys := [][]byte{
				[]byte(vacuumCollectionRootDescriptorPrefix + "spans_primary"),
				[]byte(vacuumCollectionRootDescriptorPrefix + "spans_idx_ts"),
			}
			expectedCols := []map[string][]byte{
				make(map[string][]byte),
				make(map[string][]byte),
			}

			writeUserBatch := func(prefix string, start, count, version int) {
				t.Helper()
				b := d.NewBatch()
				for i := start; i < start+count; i++ {
					k := fmt.Sprintf("%s-%05d", prefix, i)
					v := leafPackContentionPayload(i, version)
					if err := b.Set([]byte(k), v); err != nil {
						_ = b.Close()
						t.Fatalf("Set(%s): %v", k, err)
					}
					expectedUser[k] = v
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					t.Fatalf("WriteSync(%s): %v", prefix, err)
				}
				if err := b.Close(); err != nil {
					t.Fatalf("Close(%s): %v", prefix, err)
				}
			}

			// Seed initial collection roots in Gen 1 so collection leaves live
			// in sealed source generations alongside user-root leaves.
			initInputs := make([]OrderedRootPublishInput, len(colDescKeys))
			for ci := range colDescKeys {
				mt, err := memtable.NewWithCapacityMode(64<<10, memtable.ModeBTree)
				if err != nil {
					t.Fatalf("memtable.New: %v", err)
				}
				for i := 0; i < 120; i++ {
					k := fmt.Sprintf("col%d-k-%05d", ci, i)
					v := leafPackContentionPayload(ci*1000+i, 1)
					mt.Set([]byte(k), v)
					expectedCols[ci][k] = v
				}
				mt.Freeze()
				initInputs[ci] = OrderedRootPublishInput{
					Iter:          mt.NewIterator(nil, nil),
					StoragePolicy: OrderedRootStorageValueLogLeaves,
				}
			}
			if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(initInputs, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
				mt, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
				if err != nil {
					return nil, err
				}
				for ci, descKey := range colDescKeys {
					mt.Set(descKey, encodeCollectionRootDescriptorRootID(rootIDs[ci]))
				}
				mt.Freeze()
				return mt.NewIterator(nil, nil), nil
			}); err != nil {
				t.Fatalf("initial collection publish: %v", err)
			}

			// Populate multiple sealed generations with partial dead data.
			writeUserBatch("dead", 0, 160, 1)
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf 1: %v", err)
			}
			writeUserBatch("pack-a", 0, 180, 1)
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf 2: %v", err)
			}
			writeUserBatch("pack-b", 0, 180, 1)
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf 3: %v", err)
			}

			// Overwrite 100% of dead and 75% of pack-a/pack-b into newer generations.
			writeUserBatch("dead", 0, 160, 2)
			writeUserBatch("pack-a", 0, 135, 2)
			writeUserBatch("pack-b", 0, 135, 2)
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatalf("rotateLeaf 4: %v", err)
			}
			writeUserBatch("anchor", 0, 16, 1)
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint 1: %v", err)
			}
			writeUserBatch("anchor", 0, 16, 2)
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint 2: %v", err)
			}

			// Start continuous concurrent writer touching:
			//  - new hot user keys
			//  - overwrites of live keys inside the packed source generations
			//  - deletes of keys inside the packed source generations
			//  - collection-root updates on both collections
			var mu sync.Mutex
			stop := make(chan struct{})
			var writerErr atomic.Value
			var totalConcurrentCommits atomic.Int64
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				for step := 1; ; step++ {
					select {
					case <-stop:
						return
					default:
					}
					b := d.NewBatch()
					hotKey := fmt.Sprintf("live-hot-%06d", step)
					hotVal := leafPackContentionPayload(step, 100+step)
					if err := b.Set([]byte(hotKey), hotVal); err != nil {
						_ = b.Close()
						writerErr.Store(err)
						return
					}
					// Also overwrite/delete keys that live inside pack-a/pack-b.
					srcIdx := 140 + (step % 30)
					srcKey := fmt.Sprintf("pack-a-%05d", srcIdx)
					var srcVal []byte
					deleting := step%5 == 0
					if deleting {
						if err := b.Delete([]byte(srcKey)); err != nil {
							_ = b.Close()
							writerErr.Store(err)
							return
						}
					} else {
						srcVal = leafPackContentionPayload(srcIdx, 200+step)
						if err := b.Set([]byte(srcKey), srcVal); err != nil {
							_ = b.Close()
							writerErr.Store(err)
							return
						}
					}
					if err := b.Write(); err != nil {
						_ = b.Close()
						writerErr.Store(err)
						return
					}
					_ = b.Close()
					mu.Lock()
					expectedUser[hotKey] = hotVal
					if deleting {
						delete(expectedUser, srcKey)
					} else {
						expectedUser[srcKey] = srcVal
					}
					mu.Unlock()
					totalConcurrentCommits.Add(1)

					// Every 3rd step, also mutate one of the collection roots.
					if step%3 == 0 {
						ci := (step / 3) % len(colDescKeys)
						colKey := fmt.Sprintf("col%d-k-%05d", ci, step%150)
						colVal := leafPackContentionPayload(ci*10000+step, 300+step)
						mt, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
						if err != nil {
							writerErr.Store(err)
							return
						}
						mt.Set([]byte(colKey), colVal)
						mt.Freeze()

						snap := d.AcquireSnapshot()
						if snap == nil {
							writerErr.Store(errors.New("nil snapshot in collection writer"))
							return
						}
						pubErr := publishLeafPackTestCollectionDelta(t, d, snap, colDescKeys[ci], mt)
						if closeErr := snap.Close(); closeErr != nil {
							writerErr.Store(closeErr)
							return
						}
						if pubErr != nil {
							if errors.Is(pubErr, ErrRootPublicationBasisMismatch) || errors.Is(pubErr, errDurableRootCandidateStale) || compactStorageOnlyStaleRootError(pubErr) {
								// Concurrent pack relocated the collection root or advanced the durable slot; retry on next loop.
								continue
							}
							writerErr.Store(pubErr)
							return
						}
						mu.Lock()
						expectedCols[ci][colKey] = colVal
						mu.Unlock()
						totalConcurrentCommits.Add(1)
					}
					time.Sleep(1 * time.Millisecond)
				}
			}()

			// Wait until the concurrent writer is actively committing before packing.
			deadline := time.Now().Add(5 * time.Second)
			for totalConcurrentCommits.Load() < 5 && time.Now().Before(deadline) {
				time.Sleep(2 * time.Millisecond)
			}

			// Writers can advance the commit sequence during either advisory
			// debt scan. Use the pinned snapshot while they run and require
			// an exact audit after they drain, before any follow-up GC.
			opts := CompactStorageOptions{
				AllowStaleAuditSnapshot:         true,
				Mode:                            CompactStorageFull,
				LeafPackMinExpectedReclaimBytes: 1,
				LeafPackMinReclaimPerCopyPPM:    1,
				LeafPackMaxGenerationsPerPass:   4,
				LeafPackMaxPasses:               2,
			}
			stats, err := d.CompactStorage(context.Background(), opts)
			close(stop)
			wg.Wait()

			if wErr := writerErr.Load(); wErr != nil {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("concurrent writer error: %v", wErr)
			}
			if err != nil {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("CompactStorage under continuous writes failed: %v (phases=%+v)", err, stats.Phases)
			}
			opts.AllowStaleAuditSnapshot = false
			if _, err := d.CompactStoragePlan(context.Background(), opts); err != nil {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("strict post-pack audit: %v", err)
			}
			if totalConcurrentCommits.Load() < 10 {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("expected >=10 concurrent commits during pack, got %d", totalConcurrentCommits.Load())
			}

			var packedPages int
			var totalAborts int
			for _, p := range stats.LeafGenerationPacks {
				if p.Ran {
					packedPages += p.Pack.LeafPagesCopied
					totalAborts += p.Pack.CopyAborts
				}
			}
			if packedPages == 0 {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("expected LeafGenerationPack to copy pages under continuous writes, stats=%+v phases=%+v", stats.LeafGenerationPacks, stats.Phases)
			}
			if totalAborts != 0 {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("expected 0 CopyAborts with delta rebase, got %d (packs=%+v)", totalAborts, stats.LeafGenerationPacks)
			}
			gcDeleted := stats.LeafGenerationGC.GenerationsDeleted + stats.LeafGenerationGC.FilesDeleted
			if gcDeleted == 0 {
				// Advance both alternating durable meta slots past pre-pack roots
				// so packed source generations are no longer fallback-slot pinned.
				if cpErr := d.Checkpoint(); cpErr != nil {
					closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
					t.Fatalf("post-pack Checkpoint 1: %v", cpErr)
				}
				if cpErr := d.Checkpoint(); cpErr != nil {
					closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
					t.Fatalf("post-pack Checkpoint 2: %v", cpErr)
				}
				gcStats, gcErr := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{})
				if gcErr != nil {
					closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
					t.Fatalf("post-pack LeafGenerationGC: %v", gcErr)
				}
				gcDeleted = gcStats.GenerationsDeleted + gcStats.FilesDeleted
			}
			if gcDeleted == 0 {
				closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
				t.Fatalf("expected LeafGenerationGC to reclaim packed/dead generations, compactGC=%+v", stats.LeafGenerationGC)
			}

			verifyLeafPackRebaseMapAndCollections(t, d, expectedUser, colDescKeys, expectedCols)
			closeLeafGenerationPackPublicationTestDB(t, d, leafLog)

			reopenOpts := leafGenerationPackPublicationTestOptions(dir)
			if encrypted {
				reopenOpts.EncryptionKeyRing = newTestEncryptionKeyRing(t, 1, 0x54)
			}
			reopened, err := Open(reopenOpts)
			if err != nil {
				t.Fatalf("reopen(encrypted=%v): %v", encrypted, err)
			}
			defer func() { _ = reopened.Close() }()
			verifyLeafPackRebaseMapAndCollections(t, reopened, expectedUser, colDescKeys, expectedCols)
		})
	}
}

func leafPackTestCollectionRoot(snap *Snapshot, descKey []byte) (uint64, error) {
	raw, err := snap.GetAtRoot(snap.state.SystemRootPageID, descKey)
	if err != nil {
		return 0, err
	}
	roots, err := decodeCollectionRootDescriptorRootIDs(descKey, raw, false)
	if err != nil {
		return 0, err
	}
	return roots[0], nil
}

func publishLeafPackTestCollectionDelta(t *testing.T, d *DB, basis *Snapshot, descKey []byte, delta memtable.Table) error {
	t.Helper()
	baseRoot, err := leafPackTestCollectionRoot(basis, descKey)
	if err != nil {
		return fmt.Errorf("read collection root %q: %w", descKey, err)
	}
	// A page ID identifies a collection root only in its own index generation.
	// Keep basis pinned through publish and compare the descriptor while the
	// publisher holds the write lock, as production collection writers do.
	preflight := func() error {
		current := d.AcquireSnapshot()
		if current == nil {
			return ErrClosed
		}
		sameIndex := current.idx == basis.idx
		var currentRoot uint64
		var readErr error
		if sameIndex {
			currentRoot, readErr = leafPackTestCollectionRoot(current, descKey)
		}
		if err := errors.Join(readErr, current.Close()); err != nil {
			return err
		}
		if !sameIndex || currentRoot != baseRoot {
			return ErrRootPublicationBasisMismatch
		}
		return nil
	}
	_, _, err = d.PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      baseRoot,
		Iter:          delta.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, preflight, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	return err
}

func TestLeafGenerationPackCollectionDeltaRejectsStaleDescriptor(t *testing.T) {
	d, leafLog := openLeafPackRebaseTestDB(t, t.TempDir(), false)
	defer closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "stale_delta")
	initial := mustFrozenRawMemtable(t, "record", "initial")
	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          initial.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("seed collection root: %v", err)
	}
	basis := d.AcquireSnapshot()
	if basis == nil {
		t.Fatal("missing basis snapshot")
	}
	defer basis.Close()
	if err := publishLeafPackTestCollectionDelta(t, d, basis, descKey, mustFrozenRawMemtable(t, "record", "committed")); err != nil {
		t.Fatalf("advance collection root: %v", err)
	}
	stale := mustFrozenRawMemtable(t, "record", "stale")
	if err := publishLeafPackTestCollectionDelta(t, d, basis, descKey, stale); !errors.Is(err, ErrRootPublicationBasisMismatch) {
		t.Fatalf("publish stale collection delta: got %v, want %v", err, ErrRootPublicationBasisMismatch)
	}
	if got := readCollectionRootValue(t, d, string(descKey), []byte("record")); string(got) != "committed" {
		t.Fatalf("record after rejected delta = %q, want committed", got)
	}
}

func TestLeafGenerationPack_RebasesOverLeafGenerationSealAndActiveWrites(t *testing.T) {
	dir := t.TempDir()
	d, leafLog := openLeafPackRebaseTestDB(t, dir, false)
	if noPackPromotion() {
		verifyRebaseRefusal(t, d, leafLog, false, 768)
		return
	}
	candidate := prepareLeafGenerationPackTestCandidate(t, d, leafLog, 768)

	var injected atomic.Bool
	unregister := registerLeafGenerationPackCopyHook(func(event leafGenerationPackCopyEvent) {
		if event.Phase != leafGenerationPackCopyComplete || !injected.CompareAndSwap(false, true) {
			return
		}
		if err := d.SetSync([]byte("seal-rebase-before-rotate"), []byte("v1")); err != nil {
			t.Errorf("SetSync before rotate: %v", err)
			return
		}
		// Advance the test leafLog sequence past the staged packed file IDs
		// (matching production shared LeafPageLogSequenceReserver) before
		// rotating the active leaf generation, which bumps LeafGenerationStateVersion
		// and registers a brand-new active leaf segment while leaving the packed
		// source generation sealed and unchanged.
		for _, fid := range event.CreatedFileIDs {
			rawID := fid
			if _, seq := valuelog.DecodeFileID(fid); seq > 0 {
				rawID = seq
			}
			if rawID > leafLog.leafSeq {
				leafLog.leafSeq = rawID
			}
		}
		if err := leafLog.rotateLeaf(); err != nil {
			t.Errorf("rotateLeaf during pack: %v", err)
			return
		}
		if err := d.SetSync([]byte("seal-rebase-after-rotate"), []byte("v2")); err != nil {
			t.Errorf("SetSync after rotate: %v", err)
		}
	})
	stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{candidate.generation.GenerationID},
		Force:         true,
		Sync:          true,
	})
	unregister()
	if err != nil {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatalf("LeafGenerationPack failed across active generation seal: %v", err)
	}
	if !injected.Load() {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatal("expected copy hook to fire")
	}
	if stats.CopyAttempts != 1 || stats.CopyAborts != 0 {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatalf("expected CopyAttempts=1 CopyAborts=0, got %+v", stats)
	}
	closeLeafGenerationPackPublicationTestDB(t, d, leafLog)

	reopened, err := Open(leafGenerationPackPublicationTestOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for k, want := range map[string]string{
		"seal-rebase-before-rotate": "v1",
		"seal-rebase-after-rotate":  "v2",
	} {
		got, err := reopened.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("reopen Get(%q)=%q err=%v want %q", k, got, err, want)
		}
	}
}

func TestLeafGenerationPack_RebaseAllSourceKeysOverwrittenNoOp(t *testing.T) {
	dir := t.TempDir()
	d, leafLog := openLeafPackRebaseTestDB(t, dir, false)

	// Gen 1: 64 keys that will ALL be overwritten during the pack copy hook.
	b := d.NewBatch()
	for i := 0; i < 64; i++ {
		if err := b.Set([]byte(fmt.Sprintf("wipe-%04d", i)), leafPackContentionPayload(i, 1)); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	// Anchor generation so Gen 1 is sealed and eligible for pack.
	if err := d.SetSync([]byte("anchor-key"), leafPackContentionPayload(999, 1)); err != nil {
		t.Fatalf("SetSync anchor: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	plan, err := d.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil || len(plan.CandidateGenerationIDs) == 0 {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatalf("LeafGenerationPlan: candidates=%v err=%v", plan.CandidateGenerationIDs, err)
	}
	targetGen := plan.CandidateGenerationIDs[0]

	verify := packRefusalWitness(t, d)
	var overwritten atomic.Bool
	unregister := registerLeafGenerationPackCopyHook(func(event leafGenerationPackCopyEvent) {
		if event.Phase != leafGenerationPackCopyComplete || !overwritten.CompareAndSwap(false, true) {
			return
		}
		wb := d.NewBatch()
		for i := 0; i < 64; i++ {
			if err := wb.Set([]byte(fmt.Sprintf("wipe-%04d", i)), leafPackContentionPayload(i, 2)); err != nil {
				t.Errorf("overwrite Set: %v", err)
				_ = wb.Close()
				return
			}
		}
		if err := wb.WriteSync(); err != nil {
			t.Errorf("overwrite WriteSync: %v", err)
		}
		_ = wb.Close()
	})
	stats, err := d.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{targetGen},
		Force:         true,
		Sync:          true,
	})
	unregister()
	if verify != nil {
		func() {
			defer closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
			verifyDirectPackRefusal(t, d, verify, stats, err)
			if overwritten.Load() {
				t.Fatal("overwrite hook ran after refusal")
			}
		}()
		reopened, openErr := Open(leafGenerationPackPublicationTestOptions(dir))
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer closeNoErr(t, reopened)
		verify(reopened)
		return
	}
	if err != nil {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatalf("LeafGenerationPack all-overwritten rebase: %v", err)
	}
	if !overwritten.Load() {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatal("expected copy hook to fire")
	}
	if stats.CopyAborts != 0 || stats.LeafPagesCopied != 0 || len(stats.CreatedFileIDs) != 0 {
		closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
		t.Fatalf("expected clean no-op after all source keys overwritten, got %+v", stats)
	}
	closeLeafGenerationPackPublicationTestDB(t, d, leafLog)

	reopened, err := Open(leafGenerationPackPublicationTestOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("wipe-%04d", i)
		got, err := reopened.Get([]byte(k))
		want := leafPackContentionPayload(i, 2)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("reopen Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestLeafGenerationPack_RebaseFailsClosedOnIndexSwap(t *testing.T) {
	dir := t.TempDir()
	d, leafLog := openLeafPackRebaseTestDB(t, dir, false)
	defer closeLeafGenerationPackPublicationTestDB(t, d, leafLog)
	_ = prepareLeafGenerationPackTestCandidate(t, d, leafLog, 256)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	basis := captureLeafGenerationPackCopyBasis(snap, nil, 0, false)
	_ = snap.Close()

	if !d.leafGenerationPackCanRebase(basis) {
		t.Fatal("expected leafGenerationPackCanRebase=true before index swap")
	}
	if err := d.VacuumIndexOnline(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnline: %v", err)
	}
	if d.leafGenerationPackCanRebase(basis) {
		t.Fatal("expected leafGenerationPackCanRebase=false after VacuumIndexOnline swapped idx")
	}
}
