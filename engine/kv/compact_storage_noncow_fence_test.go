package kv

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	treedbdb "treedb.dev/engine/db"
)

func listSegmentNamesByPrefix(t *testing.T, dir, prefix string) map[string]int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]int64{}
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	out := make(map[string]int64)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		if prefix != "" && !strings.HasPrefix(e.Name(), prefix) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("Info(%s): %v", e.Name(), err)
		}
		out[e.Name()] = info.Size()
	}
	return out
}

func TestCompactStorageNonCOW_DoesNotRotateTinyActiveValueOrLeafLanes(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALDurable, dir)
	opts.MemtableMode = "btree"
	opts.IndexOuterLeavesInValueLog = true
	opts.JournalLanes = 4
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.PointerThreshold = 128
	opts.ValueLog.Compression = ValueLogCompressionOff
	opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold
	opts.ValueLog.Generational.HotSegmentTargetBytes = 8 << 20
	opts.ValueLog.Generational.WarmSegmentTargetBytes = 8 << 20
	opts.ValueLog.Generational.ColdSegmentTargetBytes = 8 << 20
	opts.ValueLog.Generational.LeafSegmentTargetBytes = 8 << 20

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if db.cached == nil || db.cached.COWMode() {
		t.Fatalf("expected non-COW cached DB")
	}

	val := bytes.Repeat([]byte("tiny-active-lane-"), 16)
	b := db.NewBatch()
	for i := 0; i < 64; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
			_ = b.Close()
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		t.Fatalf("Write: %v", err)
	}
	_ = b.Close()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	valueDir := treedbdb.ValueLogDirPath(dir)
	leafDir := filepath.Join(dir, "leaf_vlog")
	beforeValue := listSegmentNamesByPrefix(t, valueDir, "")
	beforeLeaf := listSegmentNamesByPrefix(t, leafDir, "")
	if len(beforeValue) == 0 || len(beforeLeaf) == 0 {
		t.Fatalf("expected non-empty value_vlog (%d) and leaf_vlog (%d)", len(beforeValue), len(beforeLeaf))
	}

	ctx := context.Background()
	if _, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageQuick}); err != nil {
		t.Fatalf("CompactStorage(Quick): %v", err)
	}

	afterValue := listSegmentNamesByPrefix(t, valueDir, "")
	afterLeaf := listSegmentNamesByPrefix(t, leafDir, "")
	for name := range afterValue {
		if _, existed := beforeValue[name]; !existed {
			t.Fatalf("auto-fenced non-COW CompactStorage rotated tiny value_vlog segment and created %s (before=%v after=%v)", name, beforeValue, afterValue)
		}
	}
	for name := range afterLeaf {
		if _, existed := beforeLeaf[name]; !existed {
			t.Fatalf("auto-fenced non-COW CompactStorage rotated tiny leaf_vlog segment and created %s (before=%v after=%v)", name, beforeLeaf, afterLeaf)
		}
	}

	// Verify explicit UnsafeValueLogReclaimFencedUnreferenced=true preserves
	// existing full maintenance-fence rotation behavior.
	if _, err := db.CompactStorage(ctx, CompactStorageOptions{
		Mode:                                    CompactStorageQuick,
		UnsafeValueLogReclaimFencedUnreferenced: true,
	}); err != nil {
		t.Fatalf("CompactStorage(explicit UnsafeValueLogReclaimFencedUnreferenced): %v", err)
	}
	afterExplicitValue := listSegmentNamesByPrefix(t, valueDir, "")
	afterExplicitLeaf := listSegmentNamesByPrefix(t, leafDir, "")
	createdValue := 0
	for name := range afterExplicitValue {
		if _, existed := afterValue[name]; !existed {
			createdValue++
		}
	}
	createdLeaf := 0
	for name := range afterExplicitLeaf {
		if _, existed := afterLeaf[name]; !existed {
			createdLeaf++
		}
	}
	if createdValue == 0 && createdLeaf == 0 {
		t.Fatalf("explicit UnsafeValueLogReclaimFencedUnreferenced=true did not preserve BeginValueLogMaintenanceFence rotation")
	}

	for i := 0; i < 64; i++ {
		got, err := db.Get([]byte(fmt.Sprintf("k-%04d", i)))
		if err != nil || !bytes.Equal(got, val) {
			t.Fatalf("Get(k-%04d) mismatch: len=%d err=%v", i, len(got), err)
		}
	}
}

func TestCompactStorageNonCOW_ReclaimsRotatedDeadSegmentsWithoutRotatingTinyActiveLanes(t *testing.T) {
	dir := t.TempDir()
	opts := planDebtTestOptions(dir, -1)
	opts.MemtableMode = "btree"

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if db.cached == nil || db.cached.COWMode() {
		t.Fatalf("expected non-COW cached DB")
	}

	const numKeys = 48
	const rounds = 8
	expected := make(map[string][]byte, numKeys)
	for round := 0; round < rounds; round++ {
		b := db.NewBatch()
		for i := 0; i < numKeys; i++ {
			k := fmt.Sprintf("k-%04d", i)
			v := makePlanDebtPayload(i, round)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("Set: %v", err)
			}
			expected[k] = v
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("Write: %v", err)
		}
		_ = b.Close()
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	valueDir := treedbdb.ValueLogDirPath(dir)
	leafDir := filepath.Join(dir, "leaf_vlog")
	beforeValue := listSegmentNamesByPrefix(t, valueDir, "")
	beforeLeaf := listSegmentNamesByPrefix(t, leafDir, "")
	if len(beforeValue) < 6 {
		t.Fatalf("expected >= 6 value_vlog files before compact, got %d", len(beforeValue))
	}

	inUseSet := make(map[string]struct{})
	for _, p := range db.cached.ValueLogInUsePaths() {
		inUseSet[filepath.Base(p)] = struct{}{}
	}

	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageQuick}); err != nil {
		t.Fatalf("CompactStorage(Quick): %v", err)
	}

	afterValue := listSegmentNamesByPrefix(t, valueDir, "")
	afterLeaf := listSegmentNamesByPrefix(t, leafDir, "")
	if len(afterValue) >= len(beforeValue) {
		t.Fatalf("expected dead rotated value_vlog segments to be reclaimed: before=%d after=%d", len(beforeValue), len(afterValue))
	}
	for name := range inUseSet {
		if _, ok := afterValue[name]; !ok {
			t.Fatalf("active in-use value_vlog segment %s was unexpectedly rotated/deleted", name)
		}
	}
	for name := range afterLeaf {
		if _, existed := beforeLeaf[name]; !existed {
			t.Fatalf("non-COW Quick CompactStorage rotated leaf_vlog segment and created %s", name)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for k, want := range expected {
		got, err := reopened.Get([]byte(k))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("reopen Get(%q) mismatch: err=%v", k, err)
		}
	}
}

func TestCompactStorageNonCOW_ReclaimsDeadCurrentValueLogSegmentWithoutUnsafe(t *testing.T) {
	cases := []struct {
		name              string
		mode              CompactStorageMode
		outerLeavesInVLog bool
	}{
		{name: "Default", mode: CompactStorageDefault, outerLeavesInVLog: true},
		{name: "Full", mode: CompactStorageFull, outerLeavesInVLog: true},
		{name: "Exhaustive", mode: CompactStorageExhaustive, outerLeavesInVLog: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := planDebtTestOptions(dir, -1)
			opts.MemtableMode = "btree"
			opts.IndexOuterLeavesInValueLog = tc.outerLeavesInVLog
			opts.ValueLog.Generational.HotSegmentTargetBytes = 8 << 20
			opts.ValueLog.Generational.WarmSegmentTargetBytes = 8 << 20
			opts.ValueLog.Generational.ColdSegmentTargetBytes = 8 << 20
			opts.ValueLog.Generational.LeafSegmentTargetBytes = 8 << 20

			db, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = db.Close() }()
			if db.cached == nil || db.cached.COWMode() {
				t.Fatalf("expected non-COW cached DB")
			}

			const numKeys = 32
			b := db.NewBatch()
			for i := 0; i < numKeys; i++ {
				if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), makePlanDebtPayload(i, 1)); err != nil {
					_ = b.Close()
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				t.Fatalf("Write: %v", err)
			}
			_ = b.Close()
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint after write: %v", err)
			}

			valueDir := treedbdb.ValueLogDirPath(dir)
			cleanValueDir := filepath.Clean(valueDir)
			deadCurrent := make(map[string]int64)
			for _, p := range db.cached.ValueLogInUsePaths() {
				if filepath.Clean(filepath.Dir(p)) != cleanValueDir {
					continue
				}
				info, err := os.Stat(p)
				if err != nil {
					t.Fatalf("Stat(%s): %v", p, err)
				}
				if info.Size() > 0 {
					deadCurrent[filepath.Base(p)] = info.Size()
				}
			}
			if len(deadCurrent) == 0 {
				t.Fatalf("expected active non-empty value_vlog segment in ValueLogInUsePaths")
			}

			del := db.NewBatch()
			for i := 0; i < numKeys; i++ {
				if err := del.Delete([]byte(fmt.Sprintf("k-%04d", i))); err != nil {
					_ = del.Close()
					t.Fatalf("Delete: %v", err)
				}
			}
			if err := del.Write(); err != nil {
				_ = del.Close()
				t.Fatalf("Delete Write: %v", err)
			}
			_ = del.Close()
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint after delete: %v", err)
			}

			// Confirm the fully dead segment is still open and protected by ValueLogInUsePaths.
			stillInUse := make(map[string]struct{})
			for _, p := range db.cached.ValueLogInUsePaths() {
				stillInUse[filepath.Base(p)] = struct{}{}
			}
			for name := range deadCurrent {
				if _, ok := stillInUse[name]; !ok {
					t.Fatalf("expected dead segment %s to remain active in ValueLogInUsePaths before compact", name)
				}
			}

			ctx := context.Background()
			// Quick uses the non-rotating writer fence, so the dead active segment stays in place.
			if _, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageQuick}); err != nil {
				t.Fatalf("CompactStorage(Quick): %v", err)
			}
			afterQuick := listSegmentNamesByPrefix(t, valueDir, "")
			for name := range deadCurrent {
				if _, ok := afterQuick[name]; !ok {
					t.Fatalf("CompactStorage(Quick) unexpectedly rotated/reclaimed active segment %s", name)
				}
			}

			// Default/Full/Exhaustive must rotate the active lane and reclaim the fully dead
			// current segment without requiring UnsafeValueLogReclaimFencedUnreferenced.
			if _, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: tc.mode}); err != nil {
				t.Fatalf("CompactStorage(%s): %v", tc.name, err)
			}
			afterCompact := listSegmentNamesByPrefix(t, valueDir, "")
			for name := range deadCurrent {
				if _, stillExists := afterCompact[name]; stillExists {
					t.Fatalf("CompactStorage(%s) failed to reclaim fully dead current value_vlog segment %s (before=%v after=%v)", tc.name, name, deadCurrent, afterCompact)
				}
			}

			// Keep a sentinel value readable across close/reopen.
			sentinel := []byte("still-ok")
			if err := db.Set([]byte("sentinel"), sentinel); err != nil {
				t.Fatalf("Set sentinel: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			got, err := reopened.Get([]byte("sentinel"))
			if err != nil || !bytes.Equal(got, sentinel) {
				t.Fatalf("reopen Get(sentinel) = %q, err=%v", got, err)
			}
		})
	}
}
