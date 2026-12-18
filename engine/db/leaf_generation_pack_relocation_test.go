package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rootpublication"
)

func TestLeafGenerationPackRelocationFollowsAcceptance(t *testing.T) {
	for _, outcome := range []string{"success", "before_acceptance", "accepted_error"} {
		t.Run(outcome, func(t *testing.T) {
			requireLeafGenerationPackPromotionSupport(t)
			db, leafLog, dir := openLeafGenerationPackTestDB(t)
			const descriptor = "collections/root/pack/users/primary"
			value := bytes.Repeat([]byte("relocation-value|"), 16)
			_, roots, err := db.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
				Iter: mustFrozenRawMemtable(t, "doc", value).NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves,
			}}, func(roots []uint64) (iterator.UnsafeIterator, error) {
				return mustFrozenRawMemtable(t, descriptor, encodeMaintenanceRootID(roots[0])).NewIterator(nil, nil), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			oldRoot := roots[0]
			oldLeaf := requireLeafLogRootChildren(t, db, oldRoot)[0]
			if err := leafLog.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := leafLog.rotateLeaf(); err != nil {
				t.Fatal(err)
			}
			writeLeafGenerationKeys(t, db, "after", 1, 'z')
			gen := findLeafGenerationByFileID(t, loadLeafGenerationManifestOrFatal(t, dir), page.ValueLogSegmentID(oldLeaf.FileID))
			if _, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true}); err != nil {
				t.Fatal(err)
			}
			before := *db.State()
			var calls int
			var committed bool
			var relocated uint64
			var visibleRoot uint64
			var visibleValue []byte
			unregister := db.RegisterCollectionRootRelocation(func(_ *Snapshot, _ *pager.Pager, roots map[uint64]uint64) (func(bool), error) {
				relocated = roots[oldRoot]
				return func(accepted bool) {
					calls++
					committed = accepted
					if accepted {
						// Observe the already-visible roots at relocation, before an
						// ambiguous durability error deliberately poisons new admission.
						snap := db.AcquireSnapshot()
						if snap == nil {
							t.Error("no visible snapshot at accepted relocation")
							return
						}
						defer snap.Close()
						encoded, readErr := snap.GetAtRoot(db.State().SystemRootPageID, []byte(descriptor))
						if readErr != nil || len(encoded) != 8 {
							t.Errorf("visible descriptor=%x error=%v", encoded, readErr)
							return
						}
						visibleRoot = binary.BigEndian.Uint64(encoded)
						visibleValue, readErr = snap.GetAtRoot(visibleRoot, []byte("doc"))
						if readErr != nil {
							t.Errorf("visible value: %v", readErr)
						}
					}
				}, nil
			})
			defer unregister()
			injected := errors.New("before acceptance")
			restore := registerLeafGenerationPackPublishHook(func(event leafGenerationPackPublishEvent) error {
				if event.Phase == leafGenerationPackBeforeMetaWrite {
					switch outcome {
					case "before_acceptance":
						return injected
					case "accepted_error":
						db.testRootPublicationDependencyBytes.Store(rootpublication.HardPendingBytes + 1)
						db.testFailWriteMeta.Store(true)
					}
				}
				return nil
			})
			defer restore()
			defer db.testFailWriteMeta.Store(false)
			_, err = db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{GenerationIDs: []uint64{gen.GenerationID}, Sync: true, Force: true})
			db.testFailWriteMeta.Store(false)
			switch outcome {
			case "success":
				if err != nil {
					t.Fatal(err)
				}
			case "before_acceptance":
				if !errors.Is(err, injected) || CommitPublicationAccepted(err) {
					t.Fatalf("pre-acceptance error=%v", err)
				}
			case "accepted_error":
				if !errors.Is(err, errTestWriteMetaFailpoint) || !CommitPublicationAccepted(err) {
					t.Fatalf("accepted error=%v", err)
				}
			}
			accepted := outcome != "before_acceptance"
			if calls != 1 || committed != accepted {
				t.Fatalf("relocation calls=%d committed=%t want 1/%t", calls, committed, accepted)
			}
			current := db.State()
			if accepted {
				if current.CommitSeq <= before.CommitSeq || visibleRoot == oldRoot || visibleRoot != relocated {
					t.Fatalf("accepted seq=%d old=%d root=%d old=%d relocated=%d", current.CommitSeq, before.CommitSeq, visibleRoot, oldRoot, relocated)
				}
				if !bytes.Equal(visibleValue, value) {
					t.Fatalf("visible document changed: %q", visibleValue)
				}
			} else if current.CommitSeq != before.CommitSeq || readCollectionRootID(t, db, descriptor) != oldRoot {
				t.Fatalf("rejected publication advanced seq/root: %d", current.CommitSeq)
			}
		})
	}
}

func setupLeafPackCollectionRelocationDB(t *testing.T, managedCleanup bool) (*DB, *rewriteWriter, string, uint64, string, []byte) {
	t.Helper()
	requireLeafGenerationPackPromotionSupport(t)
	var (
		db      *DB
		leafLog *rewriteWriter
		dir     string
	)
	if managedCleanup {
		db, leafLog, dir = openLeafGenerationPackTestDB(t)
	} else {
		dir = t.TempDir()
		db, leafLog = openLeafGenerationPackPublicationTestDB(t, dir)
	}
	const descriptor = "collections/root/pack/users/primary"
	value := bytes.Repeat([]byte("relocation-pinned-value|"), 16)
	_, roots, err := db.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter: mustFrozenRawMemtable(t, "doc", value).NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(roots []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, descriptor, encodeMaintenanceRootID(roots[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	oldRoot := roots[0]
	// Write additional keys into the same generation, then overwrite them in a
	// newer generation so the sealed generation has reclaimable dead bytes for
	// CompactStorage selection as well as a live collection root.
	writeLeafGenerationKeys(t, db, "pack-dead", 120, 'a')
	if err := leafLog.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, db, "pack-dead", 120, 'b')
	if err := leafLog.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, db, "anchor", 8, 'z')
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, db, "anchor", 8, 'y')
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	return db, leafLog, dir, oldRoot, descriptor, value
}

func TestLeafGenerationPackRelocationPinned_RetriesAndPublishes(t *testing.T) {
	db, _, dir, oldRoot, descriptor, value := setupLeafPackCollectionRelocationDB(t, true)
	oldLeaf := requireLeafLogRootChildren(t, db, oldRoot)[0]
	gen := findLeafGenerationByFileID(t, loadLeafGenerationManifestOrFatal(t, dir), page.ValueLogSegmentID(oldLeaf.FileID))
	if _, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true}); err != nil {
		t.Fatal(err)
	}

	var prepareCalls atomic.Int32
	var committed atomic.Bool
	var relocated atomic.Uint64
	unregister := db.RegisterCollectionRootRelocation(func(_ *Snapshot, _ *pager.Pager, roots map[uint64]uint64) (func(bool), error) {
		if prepareCalls.Add(1) == 1 {
			return nil, rootpublication.ErrResourcePinned
		}
		relocated.Store(roots[oldRoot])
		return func(accepted bool) {
			committed.Store(accepted)
		}, nil
	})
	defer unregister()

	stats, err := db.LeafGenerationPack(context.Background(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{gen.GenerationID},
		Sync:          true,
		Force:         true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack failed after transient relocation pin: %v", err)
	}
	if prepareCalls.Load() != 2 {
		t.Fatalf("prepareCalls=%d, want 2", prepareCalls.Load())
	}
	if stats.CopyAttempts != 2 || stats.CopyAborts != 1 {
		t.Fatalf("CopyAttempts=%d CopyAborts=%d, want 2/1", stats.CopyAttempts, stats.CopyAborts)
	}
	if !committed.Load() {
		t.Fatalf("expected accepted relocation callback on retry")
	}
	gotRoot := readCollectionRootID(t, db, descriptor)
	if gotRoot == 0 || gotRoot == oldRoot || gotRoot != relocated.Load() {
		t.Fatalf("collection root=%d old=%d relocated=%d", gotRoot, oldRoot, relocated.Load())
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer snap.Close()
	gotVal, err := snap.GetAtRoot(gotRoot, []byte("doc"))
	if err != nil || !bytes.Equal(gotVal, value) {
		t.Fatalf("GetAtRoot(doc) err=%v val=%q want %q", err, gotVal, value)
	}
}

func TestLeafGenerationPackRelocationPinned_CompactStorageDefersAndRunsGC(t *testing.T) {
	for _, mode := range []CompactStorageMode{CompactStorageFull, CompactStorageExhaustive} {
		t.Run(string(mode), func(t *testing.T) {
			db, leafLog, _, oldRoot, descriptor, value := setupLeafPackCollectionRelocationDB(t, false)
			defer func() {
				_ = db.Close()
				if leafLog != nil {
					_ = leafLog.Close()
				}
			}()
			if mode == CompactStorageExhaustive {
				if err := leafLog.Close(); err != nil {
					t.Fatalf("close external leafLog: %v", err)
				}
				leafLog = nil
				db.SetLeafPageLog(nil)
			}

			var prepareCalls atomic.Int32
			unregister := db.RegisterCollectionRootRelocation(func(_ *Snapshot, _ *pager.Pager, _ map[uint64]uint64) (func(bool), error) {
				prepareCalls.Add(1)
				return nil, rootpublication.ErrResourcePinned
			})
			defer unregister()

			stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
				Mode:                            mode,
				LeafPackMinExpectedReclaimBytes: 1,
				LeafPackMinReclaimPerCopyPPM:    1,
				LeafPackMaxGenerationsPerPass:   4,
				LeafPackMaxPasses:               1,
			})
			if err != nil {
				t.Fatalf("CompactStorage(%s) returned error on pinned collection relocation: %v (phases=%+v)", mode, err, stats.Phases)
			}
			if prepareCalls.Load() == 0 {
				t.Fatalf("expected prepareCollectionRelocation to be invoked")
			}
			var sawDeferredPack bool
			var sawGC bool
			for _, p := range stats.Phases {
				if p.Name == "leaf-generation-pack-1" {
					if p.Status != CompactStoragePhaseStatusDeferred || !p.Skipped {
						t.Fatalf("leaf-generation-pack-1 phase=%+v, want deferred+skipped", p)
					}
					if !strings.Contains(p.Reason, rootpublication.ErrResourcePinned.Error()) {
						t.Fatalf("leaf-generation-pack-1 reason=%q, want %q", p.Reason, rootpublication.ErrResourcePinned.Error())
					}
					sawDeferredPack = true
				}
				if p.Name == "leaf-generation-gc" {
					sawGC = true
				}
			}
			if !sawDeferredPack {
				t.Fatalf("missing deferred leaf-generation-pack-1 phase: %+v", stats.Phases)
			}
			if !sawGC {
				t.Fatalf("expected leaf-generation-gc phase after deferred leaf-generation-pack-1: %+v", stats.Phases)
			}
			if gotRoot := readCollectionRootID(t, db, descriptor); gotRoot != oldRoot {
				t.Fatalf("collection root changed on deferred pack: got=%d want=%d", gotRoot, oldRoot)
			}
			snap := db.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer snap.Close()
			gotVal, err := snap.GetAtRoot(oldRoot, []byte("doc"))
			if err != nil || !bytes.Equal(gotVal, value) {
				t.Fatalf("GetAtRoot(doc) err=%v val=%q want %q", err, gotVal, value)
			}
		})
	}
}

func TestLeafGenerationPackRelocationPinned_DoesNotDeferJoinedCleanupFailure(t *testing.T) {
	db, leafLog, _, _, _, _ := setupLeafPackCollectionRelocationDB(t, false)

	injectedCleanupErr := errors.New("injected relocation pinned cleanup failure")
	var prepareCalls atomic.Int32
	unregister := db.RegisterCollectionRootRelocation(func(_ *Snapshot, _ *pager.Pager, _ map[uint64]uint64) (func(bool), error) {
		prepareCalls.Add(1)
		return nil, rootpublication.ErrResourcePinned
	})
	defer unregister()
	restoreCut := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Namespace == durabilitycut.NamespaceUnlink && event.Resource == durabilitycut.ResourceOuterLeaf {
			return injectedCleanupErr
		}
		return nil
	})

	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
		LeafPackMaxGenerationsPerPass:   4,
		LeafPackMaxPasses:               1,
	})
	restoreCut()

	if err == nil || !errors.Is(err, injectedCleanupErr) {
		_ = db.Close()
		_ = leafLog.Close()
		t.Fatalf("CompactStorage err=%v, want joined %v (phases=%+v)", err, injectedCleanupErr, stats.Phases)
	}
	if prepareCalls.Load() != 1 {
		_ = db.Close()
		_ = leafLog.Close()
		t.Fatalf("expected inner retry loop to stop immediately on mixed relocation-pinned+cleanup failure (calls=%d want 1)", prepareCalls.Load())
	}
	for _, p := range stats.Phases {
		if p.Name == "leaf-generation-pack-1" && p.Status == CompactStoragePhaseStatusDeferred {
			_ = db.Close()
			_ = leafLog.Close()
			t.Fatalf("mixed relocation-pinned+cleanup failure was falsely marked deferred: %+v", p)
		}
	}
	if errors.Is(err, ErrRecoveryRequired) {
		closePoisonedLeafGenerationPackPublicationTestDB(t, db, leafLog)
	} else {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
	}
}

func TestLeafGenerationPackRelocationPinned_ClassifierPreservesJoinedFailures(t *testing.T) {
	pinned := leafGenerationPackRelocationPinnedError{err: rootpublication.ErrResourcePinned}
	if !errors.Is(pinned, rootpublication.ErrResourcePinned) {
		t.Fatalf("leafGenerationPackRelocationPinnedError must unwrap to ErrResourcePinned")
	}
	ioFailure := errors.New("disk I/O failure")
	cases := []struct {
		name     string
		err      error
		wantPure bool
	}{
		{"nil", nil, false},
		{"raw_resource_pinned", rootpublication.ErrResourcePinned, false},
		{"pure_relocation_pinned", pinned, true},
		{"wrapped_relocation_pinned", fmt.Errorf("leaf-generation-pack-1: %w", pinned), true},
		{"joined_relocation_pinned", errors.Join(pinned, pinned), true},
		{"joined_raw_resource_pinned", errors.Join(pinned, rootpublication.ErrResourcePinned), false},
		{"joined_io_error", errors.Join(pinned, ioFailure), false},
		{"joined_recovery_required", errors.Join(pinned, ErrRecoveryRequired), false},
		{"publish_conflict", errLeafGenerationPackPublishConflict, false},
		{"other_error", ioFailure, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compactStorageOnlyLeafPackRelocationPinned(tc.err); got != tc.wantPure {
				t.Fatalf("compactStorageOnlyLeafPackRelocationPinned(%v) = %v, want %v", tc.err, got, tc.wantPure)
			}
		})
	}
}
