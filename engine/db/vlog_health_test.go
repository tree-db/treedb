package db

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestValueLogHealth_OnlineRewritePreservesUntouchedAndExcludesLeafVlog(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrsA := appendPointersInNewSegment(t, dir, 0, 1, 1000, 2, func(i int) []byte {
		return bytes.Repeat([]byte("a"), 512)
	})
	ptrsB := appendPointersInNewSegment(t, dir, 0, 2, 2000, 2, func(i int) []byte {
		return bytes.Repeat([]byte("b"), 512)
	})
	ptrsTail := appendPointersInNewSegment(t, dir, 0, 3, 3000, 1, func(i int) []byte {
		return bytes.Repeat([]byte("t"), 512)
	})

	// Seed keys so both sealed value_vlog segments are referenced.
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("a0"), ptrsA[0]); err != nil {
		t.Fatalf("set a0: %v", err)
	}
	if err := b.SetPointer([]byte("b0"), ptrsB[0]); err != nil {
		t.Fatalf("set b0: %v", err)
	}
	if err := b.SetPointer([]byte("b1"), ptrsB[1]); err != nil {
		t.Fatalf("set b1: %v", err)
	}
	if err := b.SetPointer([]byte("tail"), ptrsTail[0]); err != nil {
		t.Fatalf("set tail: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("write seed: %v", err)
	}
	closeNoErr(t, b)
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Ensure a leaf_vlog segment is registered in postSet and plant a bogus pre-fix entry for it.
	leafDir := LeafLogDirPath(dir)
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("mkdir leaf_vlog: %v", err)
	}
	leafFileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatalf("encode leaf file id: %v", err)
	}
	leafPath := filepath.Join(leafDir, "value-l255-000001.log")
	lw, err := valuelog.NewWriter(leafPath, leafFileID)
	if err != nil {
		t.Fatalf("new leaf writer: %v", err)
	}
	if _, err := lw.Append(0, nil, 9000, bytes.Repeat([]byte("L"), 4096)); err != nil {
		_ = lw.Close()
		t.Fatalf("append leaf record: %v", err)
	}
	if err := lw.Close(); err != nil {
		t.Fatalf("close leaf writer: %v", err)
	}
	if err := db.valueLogManager.RegisterSegment(leafPath, leafFileID); err != nil {
		t.Fatalf("register leaf segment: %v", err)
	}
	leafInfo, err := os.Stat(leafPath)
	if err != nil {
		t.Fatalf("stat leaf file: %v", err)
	}

	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		t.Fatalf("missing value-log set")
	}
	if _, hasLeafInSet := set.Files[leafFileID]; !hasLeafInSet {
		_ = db.valueLogManager.Release(set)
		t.Fatalf("expected leaf_vlog segment %d present in value-log set", leafFileID)
	}
	sizeB := fileSize(set.Files[ptrsB[0].FileID])
	_ = db.valueLogManager.Release(set)
	if sizeB <= 100 {
		t.Fatalf("unexpected segment B size: %d", sizeB)
	}

	wantBLive := sizeB / 2
	healthPath := valueLogHealthPath(dir)
	seedHealth := map[uint32]valueLogSegmentHealth{
		ptrsB[0].FileID: {
			SegmentBytes:        sizeB,
			LiveBytes:           wantBLive,
			LiveBytesKnown:      true,
			RewriteCount:        2,
			LastUpdatedUnixNano: 12345,
		},
		leafFileID: {
			SegmentBytes:        leafInfo.Size(),
			LiveBytes:           leafInfo.Size(),
			LiveBytesKnown:      false,
			RewriteCount:        229,
			LastUpdatedUnixNano: 12345,
		},
	}
	if err := saveValueLogHealth(healthPath, seedHealth); err != nil {
		t.Fatalf("save seed health: %v", err)
	}

	// Rewrite ONLY segment A; segment B and leaf_vlog must not be clobbered.
	if _, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{ptrsA[0].FileID},
	}); err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}

	after, err := loadValueLogHealth(healthPath)
	if err != nil {
		t.Fatalf("load health: %v", err)
	}
	if _, hasLeaf := after[leafFileID]; hasLeaf {
		t.Fatalf("expected leaf_vlog segment %d excluded from vlog_health.json, got %+v", leafFileID, after[leafFileID])
	}
	for id := range after {
		lane, _ := valuelog.DecodeFileID(id)
		if lane == rewriteLeafLogLaneID {
			t.Fatalf("unexpected leaf_vlog lane entry in vlog_health.json: id=%d entry=%+v", id, after[id])
		}
	}
	hB, ok := after[ptrsB[0].FileID]
	if !ok {
		t.Fatalf("missing untouched segment B (%d) in vlog_health.json", ptrsB[0].FileID)
	}
	if hB.LiveBytes != wantBLive || !hB.LiveBytesKnown {
		t.Fatalf("untouched segment B live bytes clobbered: got=%+v want live=%d known=true", hB, wantBLive)
	}
	if hB.RewriteCount != 2 {
		t.Fatalf("untouched segment B rewrite_count changed: got=%d want=2", hB.RewriteCount)
	}
	// Newly created rewrite output must record RewriteCount > 0 and LiveBytesKnown.
	foundCreated := false
	for id, h := range after {
		if id == ptrsA[0].FileID || id == ptrsB[0].FileID || id == ptrsTail[0].FileID {
			continue
		}
		if h.RewriteCount > 0 && h.LiveBytesKnown {
			foundCreated = true
		}
	}
	if !foundCreated {
		t.Fatalf("expected newly created rewrite output with rewrite_count>0 and live_bytes_known=true, got %+v", after)
	}
}

func TestValueLogHealth_OnlineRewriteCreatedUnreferencedAndInvalidated(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrsSrc := appendPointersInNewSegment(t, dir, 0, 1, 4000, 1, func(int) []byte {
		return bytes.Repeat([]byte("s"), 512)
	})
	ptrsNew := appendPointersInNewSegment(t, dir, 0, 2, 5000, 1, func(int) []byte {
		return bytes.Repeat([]byte("n"), 512)
	})
	ptrsKeep := appendPointersInNewSegment(t, dir, 0, 3, 6000, 1, func(int) []byte {
		return bytes.Repeat([]byte("k"), 512)
	})
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	defer func() { _ = db.valueLogManager.Release(set) }()

	srcID := ptrsSrc[0].FileID
	newID := ptrsNew[0].FileID
	keepID := ptrsKeep[0].FileID
	keepSize := fileSize(set.Files[keepID])

	healthPath := valueLogHealthPath(dir)
	if err := saveValueLogHealth(healthPath, map[uint32]valueLogSegmentHealth{
		srcID:  {SegmentBytes: fileSize(set.Files[srcID]), LiveBytes: 200, LiveBytesKnown: true, RewriteCount: 1, LastUpdatedUnixNano: 10},
		keepID: {SegmentBytes: keepSize, LiveBytes: keepSize / 3, LiveBytesKnown: true, RewriteCount: 4, LastUpdatedUnixNano: 10},
	}); err != nil {
		t.Fatalf("save seed health: %v", err)
	}

	oldIDs := map[uint32]struct{}{srcID: {}, keepID: {}}
	createdIDs := map[uint32]struct{}{newID: {}}
	invalidatedIDs := map[uint32]struct{}{srcID: {}}
	referenced := map[uint32]struct{}{srcID: {}, keepID: {}} // newID unreferenced

	if err := updateValueLogHealthAfterOnlineRewrite(dir, oldIDs, createdIDs, invalidatedIDs, referenced, set); err != nil {
		t.Fatalf("updateValueLogHealthAfterOnlineRewrite: %v", err)
	}

	got, err := loadValueLogHealth(healthPath)
	if err != nil {
		t.Fatalf("load health: %v", err)
	}
	if h := got[srcID]; h.LiveBytes != 0 || h.LiveBytesKnown {
		t.Fatalf("expected invalidated source segment marked unknown, got %+v", h)
	}
	if h := got[newID]; h.LiveBytes != 0 || !h.LiveBytesKnown || h.RewriteCount != 5 {
		t.Fatalf("expected unreferenced created segment live=0 known=true rewrite_count=5, got %+v", h)
	}
	if h := got[keepID]; h.LiveBytes != keepSize/3 || !h.LiveBytesKnown || h.RewriteCount != 4 {
		t.Fatalf("expected untouched keep segment preserved, got %+v", h)
	}
}

func TestValueLogHealth_AuditSyncGroupedFramesAndReopen(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped=%t", grouped), func(t *testing.T) {
			dir := t.TempDir()
			db, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			ptrs, wantLive, wantDead := physicalAccountingFixture(t, db, grouped, false, true)
			if wantDead <= 0 {
				_ = db.Close()
				t.Fatalf("expected positive dead bytes in fixture, got %d", wantDead)
			}
			b := db.NewBatch().(*Batch)
			keys := len(ptrs)
			if grouped {
				keys = 64 // multiple aliases referencing the same physical grouped frame
			}
			for i := 0; i < keys; i++ {
				if err := b.SetPointer([]byte(fmt.Sprintf("k/%d", i)), ptrs[i%len(ptrs)]); err != nil {
					_ = db.Close()
					t.Fatalf("set %d: %v", i, err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = db.Close()
				t.Fatalf("write: %v", err)
			}
			closeNoErr(t, b)

			healthPath := valueLogHealthPath(dir)
			// CompactStoragePlan is strictly read-only and must not create vlog_health.json.
			if _, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
				_ = db.Close()
				t.Fatalf("CompactStoragePlan: %v", err)
			}
			if _, err := os.Stat(healthPath); !os.IsNotExist(err) {
				_ = db.Close()
				t.Fatalf("expected CompactStoragePlan not to write vlog_health.json, stat err=%v", err)
			}

			// Mutating CompactStorage with rewrite disabled via high stale ratio runs the
			// revalidated audit without rewriting the segment and syncs exact live bytes.
			if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{
				Mode:                                CompactStorageFull,
				ValueLogRewriteMinSegmentStaleRatio: 0.99,
				ValueLogRewriteMinSegmentStaleBytes: 1 << 30,
				DisableZeroByteValueLogCleanup:      true,
			}); err != nil {
				_ = db.Close()
				t.Fatalf("CompactStorage: %v", err)
			}

			beforeReopen, err := loadValueLogHealth(healthPath)
			if err != nil {
				_ = db.Close()
				t.Fatalf("load health: %v", err)
			}
			h, ok := beforeReopen[ptrs[0].FileID]
			if !ok {
				_ = db.Close()
				t.Fatalf("missing segment %d in vlog_health.json: %+v", ptrs[0].FileID, beforeReopen)
			}
			if !h.LiveBytesKnown {
				_ = db.Close()
				t.Fatalf("expected live_bytes_known=true after audit sync, got %+v", h)
			}
			if h.LiveBytes != wantLive {
				_ = db.Close()
				t.Fatalf("live_bytes=%d want=%d (segment_bytes=%d)", h.LiveBytes, wantLive, h.SegmentBytes)
			}
			if gotDead := h.SegmentBytes - h.LiveBytes; gotDead != wantDead {
				_ = db.Close()
				t.Fatalf("dead_bytes=%d want=%d (segment_bytes=%d live_bytes=%d)", gotDead, wantDead, h.SegmentBytes, h.LiveBytes)
			}

			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			reopened, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("close reopen: %v", err)
			}
			afterReopen, err := loadValueLogHealth(healthPath)
			if err != nil {
				t.Fatalf("load health after reopen: %v", err)
			}
			if !reflect.DeepEqual(beforeReopen, afterReopen) {
				t.Fatalf("health changed across reopen: before=%+v after=%+v", beforeReopen, afterReopen)
			}
		})
	}
}

func TestValueLogHealth_LegacyUnknownVsMeasuredZero(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrsRef := appendPointersInNewSegment(t, dir, 0, 1, 7000, 1, func(int) []byte {
		return bytes.Repeat([]byte("r"), 512)
	})
	ptrsDead := appendPointersInNewSegment(t, dir, 0, 2, 8000, 1, func(int) []byte {
		return bytes.Repeat([]byte("d"), 512)
	})
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	defer func() { _ = db.valueLogManager.Release(set) }()

	refID := ptrsRef[0].FileID
	deadID := ptrsDead[0].FileID
	refSize := fileSize(set.Files[refID])
	deadSize := fileSize(set.Files[deadID])

	// Write a legacy pre-fix vlog_health.json omitting live_bytes_known with live_bytes == segment_bytes.
	healthPath := valueLogHealthPath(dir)
	legacy, err := json.Marshal(map[string]any{
		"segments": map[string]any{
			fmt.Sprintf("%d", refID): map[string]any{
				"segment_bytes": refSize,
				"live_bytes":    refSize,
			},
			fmt.Sprintf("%d", deadID): map[string]any{
				"segment_bytes": deadSize,
				"live_bytes":    deadSize,
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal legacy: %v", err)
	}
	if err := os.WriteFile(healthPath, legacy, 0o600); err != nil {
		t.Fatalf("write legacy: %v", err)
	}

	referenced := map[uint32]struct{}{refID: {}}
	if err := updateValueLogHealthAfterGC(dir, &valuelog.Set{Files: db.valueOnlyValueLogFiles(set.Files)}, referenced); err != nil {
		t.Fatalf("updateValueLogHealthAfterGC: %v", err)
	}

	got, err := loadValueLogHealth(healthPath)
	if err != nil {
		t.Fatalf("load health: %v", err)
	}
	hRef := got[refID]
	if hRef.LiveBytesKnown || hRef.LiveBytes != 0 {
		t.Fatalf("expected legacy referenced segment reset to unknown (live=0, known=false), got %+v", hRef)
	}
	hDead := got[deadID]
	if !hDead.LiveBytesKnown || hDead.LiveBytes != 0 {
		t.Fatalf("expected unreferenced segment marked measured zero (live=0, known=true), got %+v", hDead)
	}

	// Ensure a leaf_vlog file on disk is ignored by updateValueLogHealthAfterGC fallback scan.
	leafDir := LeafLogDirPath(dir)
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("mkdir leaf_vlog: %v", err)
	}
	leafID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 9)
	if err != nil {
		t.Fatalf("encode leaf id: %v", err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "value-l255-000009.log"), bytes.Repeat([]byte("l"), 512), 0o600); err != nil {
		t.Fatalf("write leaf file: %v", err)
	}
	if err := updateValueLogHealthAfterGC(dir, nil, referenced); err != nil {
		t.Fatalf("updateValueLogHealthAfterGC nil set: %v", err)
	}
	gotAfterScan, err := loadValueLogHealth(healthPath)
	if err != nil {
		t.Fatalf("load health after scan: %v", err)
	}
	if _, hasLeaf := gotAfterScan[leafID]; hasLeaf {
		t.Fatalf("expected leaf_vlog file ignored during GC fallback scan, got %+v", gotAfterScan[leafID])
	}
}
