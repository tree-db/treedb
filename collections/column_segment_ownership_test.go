package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/remotecolumn"
	"treedb.dev/internal/rootpublication"
)

func TestColumnSegmentOwnershipInspectionRecoveryBoundaries(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("segment reuse requires exact child creation authority")
	}
	for _, rootPoison := range []bool{false, true} {
		name := "command_wal_poison"
		if rootPoison {
			name = "root_publication_poison"
		}
		t.Run(name, func(t *testing.T) {
			dir, db, col := openTypedMinimaCollection(t)
			defer func() { _ = db.Close() }()
			insertColumnOwnedSegmentBatch(t, col, "stable")
			if err := db.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			parts := columnManifestAllPartsForCollectionM12C(t, db, col)
			if len(parts) == 0 {
				t.Fatal("missing owned parts")
			}
			path, err := columnAssetSegmentPath(db.ColumnAssetRootDir(), parts[0].AssetRef)
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("inspection recovery cut")
			var fired atomic.Bool
			restore := durabilitycut.Install(func(event durabilitycut.Event) error {
				cut := event.Resource == durabilitycut.ResourceCommandWAL && event.Point == durabilitycut.AfterDependencyFileSync
				if rootPoison {
					cut = event.Point == durabilitycut.AfterMetaWrite
				}
				if cut && fired.CompareAndSwap(false, true) {
					return injected
				}
				return nil
			})
			if rootPoison {
				err = db.SetSync([]byte("inspection-poison"), []byte("ambiguous"))
				if err == nil {
					err = db.Checkpoint()
				}
			} else {
				_, err = col.UpsertTypedBatch(typedUpsertRecoveryBatch("ambiguous", 2))
			}
			restore()
			if !fired.Load() || !errors.Is(err, injected) {
				t.Fatalf("publication cut fired=%v err=%v", fired.Load(), err)
			}
			if err := db.CheckStorageMaintenanceReady(); !errors.Is(err, backenddb.ErrRecoveryRequired) {
				t.Fatalf("poison did not block maintenance: %v", err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			plan, planErr := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{Detailed: true})
			stats, gcErr := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true})
			if rootPoison {
				if planErr == nil || plan.Complete || gcErr == nil || stats.Plan.Complete {
					t.Fatalf("new inspection bypassed root poison: plan=%+v err=%v dry=%+v err=%v", plan, planErr, stats, gcErr)
				}
			} else {
				if planErr != nil || !plan.Complete || gcErr != nil || !stats.Plan.Complete {
					t.Fatalf("WAL-poison inspection failed: plan=%+v err=%v dry=%+v err=%v", plan, planErr, stats, gcErr)
				}
				found := false
				for _, segment := range plan.SegmentEntries {
					if segment.FileID == parts[0].AssetRef.FileID {
						found = true
						if segment.ProtectedBytes != segment.Bytes || segment.ReclaimableBytes != 0 {
							t.Fatalf("owned segment not protected: %+v", segment)
						}
					}
				}
				if !found {
					t.Fatal("inspection omitted owned segment")
				}
			}
			if stats.SegmentsDeleted != 0 {
				t.Fatal("dry-run deleted segments")
			}
			if _, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{}); !errors.Is(err, backenddb.ErrRecoveryRequired) {
				t.Fatalf("destructive GC after poison=%v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatalf("inspection changed owned bytes: %v", err)
			}
			_ = db.Close()
			db = openTypedMinimaDB(t, dir)
			col, err = NewCollectionManager(db).OpenCollection("minima")
			if err != nil {
				t.Fatal(err)
			}
			if doc, err := col.Get([]byte("stable0")); err != nil || doc == nil {
				t.Fatalf("reopen lost committed row: %s, %v", doc, err)
			}
			plan, err = col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{})
			if err != nil || !plan.Complete {
				t.Fatalf("reopened inspection=%+v err=%v", plan, err)
			}
		})
	}
}

func insertColumnOwnedSegmentBatch(t *testing.T, col *Collection, prefix string) {
	t.Helper()
	ids, retained, columns := typedUpsertRecoveryBatch("owned", 2)
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("%s%d", prefix, i))
		retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
	}
	if _, err := col.UpsertTypedBatch(ids, retained, columns); err != nil {
		t.Fatal(err)
	}
}

func TestColumnSegmentOwnershipReuseSuffixAndReopen(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("segment reuse requires exact child creation authority")
	}
	dir, db, col := openTypedMinimaCollection(t)
	defer func() { _ = db.Close() }()
	insertColumnOwnedSegmentBatch(t, col, "a")
	first := columnManifestAllPartsForCollectionM12C(t, db, col)
	if len(first) < 2 {
		t.Fatalf("first parts=%d", len(first))
	}
	fileID := first[0].AssetRef.FileID
	var firstEnd int64
	for _, part := range first {
		firstEnd = max(firstEnd, part.AssetRef.Offset+part.AssetRef.Length)
	}
	prefixPath, err := columnAssetSegmentPath(db.ColumnAssetRootDir(), first[0].AssetRef)
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := os.ReadFile(prefixPath)
	if err != nil {
		t.Fatal(err)
	}
	// A retained prefix stays readable across an append to the same inode.
	old := db.AcquireSnapshot()
	defer old.Close()
	insertColumnOwnedSegmentBatch(t, col, "b")
	appended, err := os.ReadFile(prefixPath)
	if err != nil || len(appended) < len(prefix) || !bytes.Equal(appended[:len(prefix)], prefix) {
		t.Fatal("append changed retained prefix")
	}
	all := columnManifestAllPartsForCollectionM12C(t, db, col)
	if len(all) <= len(first) {
		t.Fatalf("parts first=%d all=%d", len(first), len(all))
	}
	for _, part := range all {
		if part.AssetRef.FileID != fileID {
			t.Fatalf("ref=%+v did not reuse file %d", part.AssetRef, fileID)
		}
		if part.AssetRef.Generation > first[0].AssetRef.Generation && part.AssetRef.Offset < firstEnd {
			t.Fatal("append overlaps retained prefix")
		}
	}
	path, err := columnAssetSegmentPath(db.ColumnAssetRootDir(), first[0].AssetRef)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate bytes written before an interrupted publication, with no manifest ref.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Write([]byte("unacknowledged suffix")); err != nil {
		t.Fatal(err)
	}
	if err = f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	assertProtected := func() {
		t.Helper()
		plan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{Detailed: true})
		if err != nil || !plan.Complete || plan.Segments.Unknown != 0 || plan.Segments.Missing != 0 || plan.Segments.OutOfBoundsRefs != 0 {
			t.Fatalf("plan=%+v err=%v", plan, err)
		}
		for _, segment := range plan.SegmentEntries {
			if segment.FileID == fileID && (segment.ProtectedBytes != segment.Bytes || segment.UnknownBytes != 0 || segment.ReclaimableBytes != 0) {
				t.Fatalf("owned segment=%+v", segment)
			}
		}
	}
	assertProtected()
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openTypedMinimaDB(t, dir)
	col, err = NewCollectionManager(db).OpenCollection("minima")
	if err != nil {
		t.Fatal(err)
	}
	assertProtected()
	insertColumnOwnedSegmentBatch(t, col, "c")
	for _, part := range columnManifestAllPartsForCollectionM12C(t, db, col) {
		if part.AssetRef.FileID != fileID {
			t.Fatal("reopen lost segment ownership")
		}
	}
	for _, id := range []string{"a0", "b1", "c0"} {
		if doc, err := col.Get([]byte(id)); err != nil || doc == nil {
			t.Fatalf("Get %s: %s, %v", id, doc, err)
		}
	}
	assertProtected()
}

func TestColumnSegmentOwnershipAppendRejectsChangedFile(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	for _, change := range []string{"missing", "rebound", "short"} {
		t.Run(change, func(t *testing.T) {
			_, db, col := openTypedMinimaCollection(t)
			defer db.Close()
			insertColumnOwnedSegmentBatch(t, col, "a")
			parts := columnManifestAllPartsForCollectionM12C(t, db, col)
			path, err := columnAssetSegmentPath(db.ColumnAssetRootDir(), parts[0].AssetRef)
			if err != nil {
				t.Fatal(err)
			}
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "missing":
				err = os.Remove(path)
			case "rebound":
				if err = os.Rename(path, path+".original"); err == nil {
					err = os.WriteFile(path, original, 0600)
				}
			case "short":
				err = os.Truncate(path, 1)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, _ := db.StateToken()
			ids, retained, columns := typedUpsertRecoveryBatch("owned", 1)
			ids[0], retained[0] = []byte("new"), []byte(`{"id":"new"}`)
			if _, err := col.UpsertTypedBatch(ids, retained, columns); err == nil {
				t.Fatal("changed append target accepted")
			}
			after, _ := db.StateToken()
			if after != before {
				t.Fatal("failed append published a root")
			}
			got, readErr := os.ReadFile(path)
			switch change {
			case "missing":
				if !os.IsNotExist(readErr) {
					t.Fatalf("missing target was recreated: %v", readErr)
				}
			case "short":
				if readErr != nil || !bytes.Equal(got, original[:1]) {
					t.Fatal("short target was modified")
				}
			case "rebound":
				if readErr != nil || !bytes.Equal(got, original) {
					t.Fatal("rebound target was modified")
				}
			}
		})
	}
}

func TestColumnSegmentOwnershipRotation(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	_, db, col := openTypedMinimaCollection(t)
	defer db.Close()
	insertColumnOwnedSegmentBatch(t, col, "a")
	first := columnManifestAllPartsForCollectionM12C(t, db, col)
	path, err := columnAssetSegmentPath(db.ColumnAssetRootDir(), first[0].AssetRef)
	if err != nil {
		t.Fatal(err)
	}
	// An unacknowledged physical suffix also counts against the append target.
	if err = os.Truncate(path, columnPhysicalAssetSegmentTargetBytes); err != nil {
		t.Fatal(err)
	}
	insertColumnOwnedSegmentBatch(t, col, "b")
	all := columnManifestAllPartsForCollectionM12C(t, db, col)
	rotated := false
	for _, part := range all {
		if part.AssetRef.Generation > first[0].AssetRef.Generation {
			rotated = true
			if part.AssetRef.FileID == first[0].AssetRef.FileID {
				t.Fatal("full segment reused")
			}
		}
	}
	if !rotated {
		t.Fatal("second insert produced no rotated segment")
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() != columnPhysicalAssetSegmentTargetBytes {
		t.Fatalf("rotation modified old file: %v %v", info, err)
	}
	plan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{})
	if err != nil || !plan.Complete || plan.Segments.Unknown != 0 {
		t.Fatalf("plan=%+v err=%v", plan, err)
	}
}

func TestColumnSegmentOwnershipNormalizesFinalLiveRefs(t *testing.T) {
	row := ColumnAssetRef{Kind: ColumnAssetKindTCS1PartImage, Namespace: "owned", Generation: 1, PartID: 1, FileID: 2, Offset: 0, Length: 32, Checksum: 1}
	typed := row
	typed.Kind, typed.PartID, typed.Offset = ColumnAssetKindTCS1TypedColumnPart, 2, 128
	record := func(ref ColumnAssetRef) columnManifestRecord {
		t.Helper()
		raw, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{Ref: ref, Rows: 1, Bytes: ref.Length, PublishID: 1, GenerationID: ref.Generation, Reason: string(ColumnPublishOperationInsert)})
		if err != nil {
			t.Fatal(err)
		}
		return columnManifestRecord{key: columnManifestPartRecordKey(ref.Generation, ref.PartID), value: raw}
	}
	records := []columnManifestRecord{record(row), record(typed)}
	unmarked, err := normalizeColumnManifestSegmentOwnership(append([]columnManifestRecord(nil), records...), nil, 1, "owned")
	if err != nil || len(unmarked) != 2 {
		t.Fatalf("unmarked assets gained ownership: %v", err)
	}
	marked, err := normalizeColumnManifestSegmentOwnership(records, map[uint32]struct{}{2: {}}, 1, "owned")
	if err != nil {
		t.Fatal(err)
	}
	markerRecord := marked[len(marked)-1]
	marker, err := decodeColumnManifestSegmentOwnership(markerRecord.key, markerRecord.value)
	if err != nil || marker.Ref != typed || marker.Frontier != 160 || marker.Graph {
		t.Fatalf("marker=%+v err=%v", marker, err)
	}
	selector, err := marker.selector()
	if err != nil || selector.Kind != rootpublication.ResourceTypedColumnAsset {
		t.Fatalf("selector=%+v err=%v", selector, err)
	}
	lower, err := normalizeColumnManifestSegmentOwnership([]columnManifestRecord{record(row), markerRecord}, nil, 1, "owned")
	if err != nil {
		t.Fatal(err)
	}
	low, err := decodeColumnManifestSegmentOwnership(lower[1].key, lower[1].value)
	if err != nil || low.Ref != row || low.Frontier != 32 {
		t.Fatalf("retired maximum retained: %+v %v", low, err)
	}
	selector, err = low.selector()
	if err != nil || selector.Kind != rootpublication.ResourceColumnAsset {
		t.Fatalf("selector=%+v err=%v", selector, err)
	}
	empty, err := normalizeColumnManifestSegmentOwnership([]columnManifestRecord{lower[1]}, nil, 1, "owned")
	if err != nil || len(empty) != 0 {
		t.Fatalf("last-ref marker retained: %v %v", empty, err)
	}
	for _, bad := range [][]byte{markerRecord.value[:len(markerRecord.value)-1], append(bytes.Clone(markerRecord.value), 0)} {
		if _, err := decodeColumnManifestSegmentOwnership(markerRecord.key, bad); err == nil {
			t.Fatal("malformed marker accepted")
		}
	}
	if _, err := decodeColumnManifestSegmentOwnership(columnManifestSegmentOwnershipRecordKey(3), markerRecord.value); err == nil {
		t.Fatal("wrong file key accepted")
	}
	marker.Graph = true
	selector, err = marker.selector()
	if err != nil || selector.Kind != rootpublication.ResourceVectorGraphPack {
		t.Fatalf("graph witness selector=%+v err=%v", selector, err)
	}
}

func TestColumnSegmentOwnershipBindingRejectsForgedWitness(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	_, db, col := openTypedMinimaCollection(t)
	defer db.Close()
	insertColumnOwnedSegmentBatch(t, col, "a")
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecarsAndBudget(context.Background(), columnManifestScanAllSidecars(), 0, 0)
	if closeView != nil {
		defer closeView()
	}
	if err != nil || len(view.SegmentOwnership) != 1 {
		t.Fatalf("markers=%v err=%v", view.SegmentOwnership, err)
	}
	input := columnAssetReachabilityInputFromSnapshotView(view, columnAssetReachabilityOptionsInternal{})
	release, err := col.bindColumnSegmentOwnership(context.Background(), view, &input)
	if err != nil {
		t.Fatal(err)
	}
	release()
	for _, change := range []string{"checksum", "frontier", "graph", "duplicate"} {
		t.Run(change, func(t *testing.T) {
			bad := view
			bad.SegmentOwnership = append([]columnManifestSegmentOwnership(nil), view.SegmentOwnership...)
			switch change {
			case "checksum":
				bad.SegmentOwnership[0].Ref.Checksum++
			case "frontier":
				bad.SegmentOwnership[0].Frontier++
			case "graph":
				bad.SegmentOwnership[0].Graph = !bad.SegmentOwnership[0].Graph
			case "duplicate":
				bad.SegmentOwnership = append(bad.SegmentOwnership, bad.SegmentOwnership[0])
			}
			release, err := col.bindColumnSegmentOwnership(context.Background(), bad, &input)
			if release != nil {
				release()
			}
			if err == nil {
				t.Fatal("forged ownership accepted")
			}
		})
	}
}

func TestColumnSegmentOwnershipPlanningRetriesRotatedRoot(t *testing.T) {
	if !rootpublication.StableNamespaceCreationSupported() {
		t.Skip("segment ownership requires exact child creation authority")
	}
	for _, mode := range []string{"plan", "dry_gc", "churn"} {
		t.Run(mode, func(t *testing.T) {
			_, db, col := openTypedMinimaCollection(t)
			defer db.Close()
			insertColumnOwnedSegmentBatch(t, col, "initial")
			calls := 0
			hook := func(c *Collection) {
				if c != col {
					return
				}
				calls++
				if calls > 1 && mode != "churn" {
					return
				}
				// Evict the held scan root from the visible root and both durable slots.
				for i := 0; i < 3; i++ {
					insertColumnOwnedSegmentBatch(t, col, fmt.Sprintf("advance%d_%d_", calls, i))
					if err := db.Checkpoint(); err != nil {
						t.Fatal(err)
					}
				}
			}
			previous := columnAssetReachabilityBeforeOwnershipBindTestHook.Swap(&hook)
			defer columnAssetReachabilityBeforeOwnershipBindTestHook.Store(previous)
			var plan ColumnAssetReachabilityPlan
			var err error
			if mode == "dry_gc" {
				var stats ColumnAssetGCStats
				stats, err = col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{DryRun: true})
				plan = stats.Plan
			} else {
				plan, err = col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{})
			}
			if mode == "churn" {
				if calls != 3 || !errors.Is(err, backenddb.ErrRecoverableRootSetStale) || plan.Complete {
					t.Fatalf("unbounded or accepted churn: calls=%d plan=%+v err=%v", calls, plan, err)
				}
				return
			}
			token, _ := db.StateToken()
			if calls != 2 || err != nil || !plan.Complete || plan.PlanCommitSeq != token.CommitSeq || plan.Sources.PinnedRefs != 0 {
				t.Fatalf("retry calls=%d current=%d plan=%+v err=%v", calls, token.CommitSeq, plan, err)
			}
		})
	}
}

func TestColumnSegmentOwnershipBindingRemoteImmutable(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)
	_, db, col := openTypedMinimaCollection(t)
	defer func() { _ = db.Close() }()
	insertColumnOwnedSegmentBatch(t, col, "remote")
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecarsAndBudget(context.Background(), columnManifestScanAllSidecars(), 0, 0)
	if closeView != nil {
		defer closeView()
	}
	if err != nil || len(view.SegmentOwnership) != 1 {
		t.Fatalf("markers=%v err=%v", view.SegmentOwnership, err)
	}
	marker := view.SegmentOwnership[0]
	ns, err := columnAssetManagerNamespaceForRoot(db.ColumnAssetRootDir(), marker.Ref.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	segPath := columnAssetReachabilitySegmentPath(ns.SegmentDir, columnAssetSegmentFileName(marker.Ref.FileID))

	t.Run("skips_valid_remote", func(t *testing.T) {
		unreg := remotecolumn.Register(segPath, int64(marker.Frontier), bytes.NewReader(make([]byte, marker.Frontier)), nil)
		defer unreg()
		input := columnAssetReachabilityInputFromSnapshotView(view, columnAssetReachabilityOptionsInternal{})
		input.rootDir = db.ColumnAssetRootDir()
		release, err := col.bindColumnSegmentOwnership(context.Background(), view, &input)
		if err != nil {
			t.Fatalf("bindColumnSegmentOwnership remote valid: %v", err)
		}
		defer release()
		if len(input.ownedSegments) != 0 {
			t.Fatalf("expected remote marker skipped from local ownedSegments, got %+v", input.ownedSegments)
		}
	})

	t.Run("rejects_truncated_remote", func(t *testing.T) {
		unreg := remotecolumn.Register(segPath, int64(marker.Frontier-1), bytes.NewReader(make([]byte, marker.Frontier-1)), nil)
		defer unreg()
		input := columnAssetReachabilityInputFromSnapshotView(view, columnAssetReachabilityOptionsInternal{})
		input.rootDir = db.ColumnAssetRootDir()
		release, err := col.bindColumnSegmentOwnership(context.Background(), view, &input)
		if release != nil {
			release()
		}
		if err == nil {
			t.Fatal("expected truncated remote segment ownership marker to fail closed")
		}
	})
}

func TestColumnPublishWriteRemoteImmutableActiveSegment(t *testing.T) {
	requireStandaloneColumnProductionAuthorityTest(t)

	setup := func(t *testing.T) (*backenddb.DB, *Collection, columnManifestSegmentOwnership, string, []columnManifestPartSnapshot) {
		t.Helper()
		_, db, col := openTypedMinimaCollection(t)
		t.Cleanup(func() { _ = db.Close() })
		insertColumnOwnedSegmentBatch(t, col, "remote")
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecarsAndBudget(context.Background(), columnManifestScanAllSidecars(), 0, 0)
		if closeView != nil {
			defer closeView()
		}
		if err != nil || len(view.SegmentOwnership) != 1 {
			t.Fatalf("markers=%v err=%v", view.SegmentOwnership, err)
		}
		marker := view.SegmentOwnership[0]
		if marker.Frontier >= uint64(columnPhysicalAssetSegmentTargetBytes) {
			t.Fatalf("expected active segment frontier %d < target %d", marker.Frontier, columnPhysicalAssetSegmentTargetBytes)
		}
		ns, err := columnAssetManagerNamespaceForRoot(db.ColumnAssetRootDir(), marker.Ref.Namespace)
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		segPath := columnAssetReachabilitySegmentPath(ns.SegmentDir, columnAssetSegmentFileName(marker.Ref.FileID))
		first := columnManifestAllPartsForCollectionM12C(t, db, col)
		if len(first) == 0 {
			t.Fatal("expected initial parts")
		}
		return db, col, marker, segPath, first
	}

	t.Run("skips_valid_remote_and_writes_fresh_local", func(t *testing.T) {
		db, col, marker, segPath, first := setup(t)
		raw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("read active segment: %v", err)
		}
		unreg := remotecolumn.Register(segPath, int64(len(raw)), bytes.NewReader(raw), nil)
		defer unreg()

		insertColumnOwnedSegmentBatch(t, col, "fresh")

		all := columnManifestAllPartsForCollectionM12C(t, db, col)
		if len(all) <= len(first) {
			t.Fatalf("parts first=%d all=%d", len(first), len(all))
		}
		firstGen := first[0].AssetRef.Generation
		newParts := 0
		for _, part := range all {
			if part.AssetRef.Generation <= firstGen {
				continue
			}
			newParts++
			if part.AssetRef.FileID == marker.Ref.FileID {
				t.Fatalf("new part %+v reused remote immutable segment %d", part.AssetRef, marker.Ref.FileID)
			}
		}
		if newParts == 0 {
			t.Fatalf("expected newly written parts after generation %d, got %+v", firstGen, all)
		}
	})

	t.Run("rejects_truncated_remote", func(t *testing.T) {
		_, col, marker, segPath, _ := setup(t)
		unreg := remotecolumn.Register(segPath, int64(marker.Frontier-1), bytes.NewReader(make([]byte, marker.Frontier-1)), nil)
		defer unreg()

		ids, retained, columns := typedUpsertRecoveryBatch("owned", 2)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("trunc%d", i))
			retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		}
		_, err := col.UpsertTypedBatch(ids, retained, columns)
		if err == nil {
			t.Fatal("expected truncated remote active segment to fail closed")
		}
		if !strings.Contains(err.Error(), "remote segment ownership resource size") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("rejects_negative_remote_size", func(t *testing.T) {
		_, col, _, segPath, _ := setup(t)
		unreg := remotecolumn.Register(segPath, -1, bytes.NewReader(nil), nil)
		defer unreg()

		ids, retained, columns := typedUpsertRecoveryBatch("owned", 2)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("neg%d", i))
			retained[i] = []byte(fmt.Sprintf(`{"id":%q}`, ids[i]))
		}
		_, err := col.UpsertTypedBatch(ids, retained, columns)
		if err == nil {
			t.Fatal("expected negative remote active segment size to fail closed")
		}
		if !strings.Contains(err.Error(), "remote segment ownership resource size") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}
