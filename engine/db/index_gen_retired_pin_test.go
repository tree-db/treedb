package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"unsafe"

	"treedb.dev/engine/batch"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/lifecycle"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func trackedIndexGenCount(d *DB) int {
	d.idxMu.Lock()
	defer d.idxMu.Unlock()
	return len(d.idxAll)
}

func openRetiredPinTestDB(t *testing.T) *DB {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		ChunkSize:              64 * 1024,
		ResolvedProfile:        ProfileNoWALFast,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		d.testWhileOptimisticPublishPrepareUnlockedHook = nil
		_ = d.Close()
	})
	if err := d.Set([]byte("seed/key"), []byte("seed/val")); err != nil {
		t.Fatalf("seed Set: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("seed Checkpoint: %v", err)
	}
	return d
}

func assertRetiredIndexGenDrainedAndDisposed(t *testing.T, d *DB, oldGen *indexGen) {
	t.Helper()
	if got := trackedIndexGenCount(d); got != 1 {
		t.Fatalf("tracked index generations in db.idxAll = %d, want 1 (retired oldGen id=%d still stranded)", got, oldGen.id)
	}
	lease, err := d.AcquireStableResourceCaptureLease()
	if err != nil {
		t.Fatalf("AcquireStableResourceCaptureLease: %v", err)
	}
	defer lease.Release()
	if err := d.DrainRetiredIndexGenerations(lease); err != nil {
		t.Fatalf("DrainRetiredIndexGenerations: %v", err)
	}
	if !indexGenCloseCompleted(oldGen) {
		t.Fatalf("expected retired indexGen id=%d closeCompleted == true after drain", oldGen.id)
	}
}

func TestRetiredIndexGenReleasedWhenNonSnapshotPinsDrain(t *testing.T) {
	t.Run("BatchWriteOptimistic", func(t *testing.T) {
		d := openRetiredPinTestDB(t)
		oldGen := d.idx.Load()
		if oldGen == nil {
			t.Fatal("missing initial indexGen")
		}

		var (
			fired             atomic.Bool
			vacErr            error
			pinnedDuringHook  bool
			refsDuringHook    int32
			trackedDuringHook int
		)
		d.testWhileOptimisticPublishPrepareUnlockedHook = func() {
			if !fired.CompareAndSwap(false, true) {
				return
			}
			pinnedDuringHook = oldGen.registry.MinPinnedSeq() != math.MaxUint64
			vacErr = d.VacuumIndexOnline(context.Background())
			refsDuringHook = oldGen.refs.Load()
			trackedDuringHook = trackedIndexGenCount(d)
		}

		b := d.NewBatch().(*Batch)
		if err := b.Set([]byte("opt/k1"), []byte("opt/v1")); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Set: %v", err)
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Write: %v", err)
		}
		_ = b.Close()
		d.testWhileOptimisticPublishPrepareUnlockedHook = nil

		if !fired.Load() {
			t.Fatal("expected optimistic publish-prepare hook to fire")
		}
		if !pinnedDuringHook {
			t.Fatal("expected oldGen.registry to be pinned during optimistic write")
		}
		if vacErr != nil {
			t.Fatalf("VacuumIndexOnline during optimistic write: %v", vacErr)
		}
		if refsDuringHook != 0 || trackedDuringHook != 2 {
			t.Fatalf("during vacuum cutover with active optimistic pin: refs=%d tracked=%d, want refs=0 tracked=2", refsDuringHook, trackedDuringHook)
		}
		assertRetiredIndexGenDrainedAndDisposed(t, d, oldGen)
	})

	t.Run("OrderedRootPublishOptimistic", func(t *testing.T) {
		d := openRetiredPinTestDB(t)
		const rootKey = "collections/root/items/primary"
		publishCollection := func(baseRoot uint64, fill byte) uint64 {
			t.Helper()
			delta := batch.New(nil, d.InlineThreshold())
			defer delta.Close()
			for i := 0; i < 8; i++ {
				k := []byte(fmt.Sprintf("item-%02d", i))
				if err := delta.Set(k, bytes.Repeat([]byte{fill}, 24)); err != nil {
					t.Fatalf("delta.Set: %v", err)
				}
			}
			_, roots, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
				[]OrderedRootDeltaBatchPublishInput{{
					BaseRoot: baseRoot,
					Delta:    delta,
				}},
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					var encoded [8]byte
					binary.BigEndian.PutUint64(encoded[:], rootIDs[0])
					sysBatch := batch.New(nil, d.InlineThreshold())
					if err := sysBatch.Set([]byte(rootKey), encoded[:]); err != nil {
						_ = sysBatch.Close()
						return nil, err
					}
					return newOrderedRootDeltaBatchIterator(sysBatch, true), nil
				},
			)
			if err != nil {
				t.Fatalf("PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder: %v", err)
			}
			if len(roots) != 1 || roots[0] == 0 {
				t.Fatalf("unexpected published roots=%v", roots)
			}
			return roots[0]
		}

		colRoot := publishCollection(0, 'a')
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		oldGen := d.idx.Load()
		var (
			fired             atomic.Bool
			vacErr            error
			refsDuringHook    int32
			trackedDuringHook int
		)
		d.testWhileOptimisticPublishPrepareUnlockedHook = func() {
			if !fired.CompareAndSwap(false, true) {
				return
			}
			vacErr = d.VacuumIndexOnline(context.Background())
			refsDuringHook = oldGen.refs.Load()
			trackedDuringHook = trackedIndexGenCount(d)
		}

		_ = publishCollection(colRoot, 'b')
		d.testWhileOptimisticPublishPrepareUnlockedHook = nil

		if !fired.Load() {
			t.Fatal("expected ordered-root optimistic publish-prepare hook to fire")
		}
		if vacErr != nil {
			t.Fatalf("VacuumIndexOnline during ordered-root optimistic publish: %v", vacErr)
		}
		if refsDuringHook != 0 || trackedDuringHook != 2 {
			t.Fatalf("during vacuum cutover with active ordered-root pin: refs=%d tracked=%d, want refs=0 tracked=2", refsDuringHook, trackedDuringHook)
		}
		assertRetiredIndexGenDrainedAndDisposed(t, d, oldGen)
	})

	t.Run("VlogRewriteSwapOptimistic", func(t *testing.T) {
		d := openRetiredPinTestDB(t)
		vlogDir := ValueLogDirPath(d.dir)
		if err := os.MkdirAll(vlogDir, 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		payload := bytes.Repeat([]byte("rewrite-ptr-payload-"), 24)

		fileID1, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			t.Fatalf("EncodeFileID(1): %v", err)
		}
		path1 := filepath.Join(vlogDir, "value-l0-000001.log")
		w1, err := valuelog.NewWriterWithStableResourcePinRegistry(path1, fileID1, d.StableResourceIdentityPinRegistry())
		if err != nil {
			t.Fatalf("NewWriter(1): %v", err)
		}
		oldPtr, err := w1.Append(0, nil, 1, payload)
		if err != nil {
			_ = w1.Close()
			t.Fatalf("w1.Append: %v", err)
		}
		if err := w1.Flush(); err != nil {
			_ = w1.Close()
			t.Fatalf("w1.Flush: %v", err)
		}
		if err := w1.Close(); err != nil {
			t.Fatalf("w1.Close: %v", err)
		}
		if err := d.RegisterValueLogSegment(path1, fileID1); err != nil {
			t.Fatalf("RegisterValueLogSegment(1): %v", err)
		}

		fileID2, err := valuelog.EncodeFileID(0, 2)
		if err != nil {
			t.Fatalf("EncodeFileID(2): %v", err)
		}
		path2 := filepath.Join(vlogDir, "value-l0-000002.log")
		w2, err := valuelog.NewWriterWithStableResourcePinRegistry(path2, fileID2, d.StableResourceIdentityPinRegistry())
		if err != nil {
			t.Fatalf("NewWriter(2): %v", err)
		}
		newPtr, err := w2.Append(0, nil, 2, payload)
		if err != nil {
			_ = w2.Close()
			t.Fatalf("w2.Append: %v", err)
		}
		if err := w2.Flush(); err != nil {
			_ = w2.Close()
			t.Fatalf("w2.Flush: %v", err)
		}
		if err := w2.Close(); err != nil {
			t.Fatalf("w2.Close: %v", err)
		}
		if err := d.RegisterValueLogSegment(path2, fileID2); err != nil {
			t.Fatalf("RegisterValueLogSegment(2): %v", err)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("ptr/key"), oldPtr); err != nil {
			_ = b.Close()
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Batch.Write(ptr): %v", err)
		}
		_ = b.Close()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(ptr): %v", err)
		}

		oldGen := d.idx.Load()
		var (
			fired             atomic.Bool
			vacErr            error
			refsDuringHook    int32
			trackedDuringHook int
		)
		d.testWhileOptimisticPublishPrepareUnlockedHook = func() {
			if !fired.CompareAndSwap(false, true) {
				return
			}
			vacErr = d.VacuumIndexOnline(context.Background())
			refsDuringHook = oldGen.refs.Load()
			trackedDuringHook = trackedIndexGenCount(d)
		}

		committed, err := d.applyRewriteSwapBatchOptimisticWithOwner([]rewriteSwap{{
			key:    []byte("ptr/key"),
			oldPtr: oldPtr,
			newPtr: newPtr,
		}}, false, nil)
		d.testWhileOptimisticPublishPrepareUnlockedHook = nil
		if err != nil {
			t.Fatalf("applyRewriteSwapBatchOptimisticWithOwner: %v", err)
		}
		if committed {
			t.Fatal("expected optimistic rewrite swap to abort cleanly when VacuumIndexOnline replaced db.idx")
		}
		if !fired.Load() {
			t.Fatal("expected vlog rewrite optimistic publish-prepare hook to fire")
		}
		if vacErr != nil {
			t.Fatalf("VacuumIndexOnline during vlog rewrite optimistic swap: %v", vacErr)
		}
		if refsDuringHook != 0 || trackedDuringHook != 2 {
			t.Fatalf("during vacuum cutover with active vlog-rewrite pin: refs=%d tracked=%d, want refs=0 tracked=2", refsDuringHook, trackedDuringHook)
		}
		assertRetiredIndexGenDrainedAndDisposed(t, d, oldGen)
	})

	t.Run("RootPublicationBuildGroupCleanup_NegativeFastShardAndPositiveRegID", func(t *testing.T) {
		for _, useFastNegative := range []bool{true, false} {
			name := "positive_slow_slot"
			if useFastNegative {
				name = "negative_fast_shard"
			}
			t.Run(name, func(t *testing.T) {
				d := openRetiredPinTestDB(t)
				oldGen := d.idx.Load()
				oldGen.acquire()
				if err := d.VacuumIndexOnline(context.Background()); err != nil {
					d.releaseIndexWithDrain(oldGen, false)
					t.Fatalf("VacuumIndexOnline: %v", err)
				}

				var regID int64
				if useFastNegative {
					regID, _ = oldGen.registry.RegisterFastWithHintAndOwner(1, -1, lifecycle.PinOwnerBuildGroup)
					if regID >= 0 {
						d.releaseIndexWithDrain(oldGen, false)
						t.Fatalf("expected negative fast-shard regID < 0, got %d", regID)
					}
				} else {
					var fillers []int64
					for seq := uint64(100); ; seq++ {
						id, err := oldGen.registry.RegisterWithOwner(seq, lifecycle.PinOwnerBuildGroup)
						if err != nil {
							for _, fid := range fillers {
								oldGen.registry.Unregister(fid)
							}
							d.releaseIndexWithDrain(oldGen, false)
							t.Fatalf("RegisterWithOwner(%d): %v", seq, err)
						}
						if id > 0 {
							regID = id
							break
						}
						fillers = append(fillers, id)
					}
					for _, fid := range fillers {
						oldGen.registry.Unregister(fid)
					}
					if regID <= 0 {
						d.releaseIndexWithDrain(oldGen, false)
						t.Fatalf("expected positive slow-slot regID > 0, got %d", regID)
					}
				}

				d.releaseIndexWithDrain(oldGen, false)
				if gotRefs, gotTracked := oldGen.refs.Load(), trackedIndexGenCount(d); gotRefs != 0 || gotTracked != 2 {
					oldGen.registry.Unregister(regID)
					t.Fatalf("after releaseIndexWithDrain while build group pinned: refs=%d tracked=%d, want refs=0 tracked=2", gotRefs, gotTracked)
				}

				group := &RootPublicationBuildGroup{
					db:         d,
					idx:        oldGen,
					registryID: regID,
					registered: true,
				}
				if err := group.Close(); err != nil {
					t.Fatalf("group.Close: %v", err)
				}
				assertRetiredIndexGenDrainedAndDisposed(t, d, oldGen)
			})
		}
	})

	t.Run("RecoverableRootSetRelease_NilStableSnapshot", func(t *testing.T) {
		d := openRetiredPinTestDB(t)
		oldGen := d.idx.Load()
		oldGen.acquire()
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			d.releaseIndexWithDrain(oldGen, false)
			t.Fatalf("VacuumIndexOnline: %v", err)
		}

		regID, _, err := oldGen.registry.RegisterWithHintAndOwner(1, -1, lifecycle.PinOwnerRecoverableRoot)
		if err != nil {
			d.releaseIndexWithDrain(oldGen, false)
			t.Fatalf("RegisterWithHintAndOwner: %v", err)
		}
		d.releaseIndexWithDrain(oldGen, false)
		if gotRefs, gotTracked := oldGen.refs.Load(), trackedIndexGenCount(d); gotRefs != 0 || gotTracked != 2 {
			oldGen.registry.Unregister(regID)
			t.Fatalf("after releaseIndexWithDrain while recoverable-root pinned: refs=%d tracked=%d, want refs=0 tracked=2", gotRefs, gotTracked)
		}

		metadata := d.valueLogIdentityPins.MetadataOwner()
		charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(RecoverableRootSet{})))
		if err := metadata.AddPending(charge); err != nil {
			oldGen.registry.Unregister(regID)
			t.Fatalf("metadata.AddPending: %v", err)
		}
		custody, err := rootpublication.NewOriginalCleanupCustody(d.valueLogIdentityPins, metadata)
		if err != nil {
			metadata.RemovePending(charge)
			oldGen.registry.Unregister(regID)
			t.Fatalf("NewOriginalCleanupCustody: %v", err)
		}
		set := &RecoverableRootSet{
			db:                  d,
			metadata:            metadata,
			metadataCharge:      charge,
			custody:             custody,
			identityPinRegistry: d.valueLogIdentityPins,
			identityPins:        rootpublication.NewIdentityCapacityTable[recoverableIdentityPin](metadata),
			oldestRegistryID:    regID,
			idx:                 oldGen,
			stableSnapshot:      nil,
		}
		set.failure.payload = set
		if err := set.ReleaseWithError(); err != nil {
			t.Fatalf("set.ReleaseWithError: %v", err)
		}
		assertRetiredIndexGenDrainedAndDisposed(t, d, oldGen)
	})

	t.Run("DrainRetiredIndexGenerations_SweepsUnpinnedStrandedGeneration", func(t *testing.T) {
		d := openRetiredPinTestDB(t)
		oldGen := d.idx.Load()
		oldGen.acquire()
		if err := d.VacuumIndexOnline(context.Background()); err != nil {
			d.releaseIndexWithDrain(oldGen, false)
			t.Fatalf("VacuumIndexOnline: %v", err)
		}

		regID, err := oldGen.registry.Register(1)
		if err != nil {
			d.releaseIndexWithDrain(oldGen, false)
			t.Fatalf("Register: %v", err)
		}
		d.releaseIndexWithDrain(oldGen, false)
		// Directly unregister on the registry to simulate a bypassed Unregister
		// leaving an unpinned refs==0 generation stranded in db.idxAll.
		oldGen.registry.Unregister(regID)
		if got := trackedIndexGenCount(d); got != 2 {
			t.Fatalf("expected stranded generation in db.idxAll before DrainRetiredIndexGenerations, tracked=%d", got)
		}

		lease, err := d.AcquireStableResourceCaptureLease()
		if err != nil {
			t.Fatalf("AcquireStableResourceCaptureLease: %v", err)
		}
		defer lease.Release()
		if err := d.DrainRetiredIndexGenerations(lease); err != nil {
			t.Fatalf("DrainRetiredIndexGenerations: %v", err)
		}
		if got := trackedIndexGenCount(d); got != 1 {
			t.Fatalf("tracked index generations after DrainRetiredIndexGenerations = %d, want 1", got)
		}
		if !indexGenCloseCompleted(oldGen) {
			t.Fatalf("expected stranded retired indexGen id=%d closeCompleted == true after DrainRetiredIndexGenerations", oldGen.id)
		}
	})
}
