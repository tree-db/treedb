package proofs

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	cacheSnapshotDomain = "cache_snapshot"
)

func cacheSnapshotGoldenSeeds() []GoldenVector {
	return []GoldenVector{
		{
			Name: "swizzle_basic_hit_and_invalidate",
			Op:   "run_swizzle_trace",
			Input: json.RawMessage(`{
				"ops": [
					{"op": "put", "domain": 0, "page_id": 20, "version": 1},
					{"op": "put", "domain": 0, "page_id": 21, "version": 2},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 1},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 0, "expected_page_id": 21},
					{"op": "invalidate", "domain": 0, "page_id": 21},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 0, "expected_page_id": 21}
				]
			}`),
		},
		{
			Name: "swizzle_3way_hash_collision_eviction",
			Op:   "run_swizzle_trace",
			Input: json.RawMessage(`{
				"ops": [
					{"op": "put", "domain": 0, "page_id": 20, "version": 1},
					{"op": "put", "domain": 0, "page_id": 10, "version": 10},
					{"op": "put", "domain": 0, "page_id": 10956, "version": 20},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 2},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 0, "expected_page_id": 10956},
					{"op": "put", "domain": 0, "page_id": 17721, "version": 30},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 0, "expected_page_id": 10956}
				]
			}`),
		},
		{
			Name: "swizzle_epoch_bump_clear_cache",
			Op:   "run_swizzle_trace",
			Input: json.RawMessage(`{
				"ops": [
					{"op": "put", "domain": 0, "page_id": 20, "version": 1},
					{"op": "put", "domain": 0, "page_id": 21, "version": 2},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 1},
					{"op": "put", "domain": 1, "page_id": 100020, "version": 3},
					{"op": "put", "domain": 1, "page_id": 100021, "version": 4},
					{"op": "install", "parent_entry_id": 2, "child_entry_id": 3},
					{"op": "clear", "domain": 0},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 0, "expected_page_id": 21},
					{"op": "follow", "parent_entry_id": 2, "expected_domain": 1, "expected_page_id": 100021}
				]
			}`),
		},
		{
			Name: "swizzle_cross_domain_isolated",
			Op:   "run_swizzle_trace",
			Input: json.RawMessage(`{
				"ops": [
					{"op": "put", "domain": 0, "page_id": 20, "version": 1},
					{"op": "put", "domain": 1, "page_id": 100020, "version": 2},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 1},
					{"op": "install", "parent_entry_id": 1, "child_entry_id": 0},
					{"op": "put", "domain": 0, "page_id": 21, "version": 3},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 2},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 1, "expected_page_id": 21}
				]
			}`),
		},
		{
			Name: "swizzle_two_parent_backlink_cap",
			Op:   "run_swizzle_trace",
			Input: json.RawMessage(`{
				"ops": [
					{"op": "put", "domain": 0, "page_id": 30, "version": 1},
					{"op": "put", "domain": 0, "page_id": 31, "version": 2},
					{"op": "put", "domain": 0, "page_id": 32, "version": 3},
					{"op": "put", "domain": 0, "page_id": 33, "version": 4},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 3},
					{"op": "install", "parent_entry_id": 1, "child_entry_id": 3},
					{"op": "install", "parent_entry_id": 2, "child_entry_id": 3}
				]
			}`),
		},
		{
			Name: "swizzle_page_reuse_new_version",
			Op:   "run_swizzle_trace",
			Input: json.RawMessage(`{
				"ops": [
					{"op": "put", "domain": 0, "page_id": 40, "version": 1},
					{"op": "put", "domain": 0, "page_id": 41, "version": 100},
					{"op": "install", "parent_entry_id": 0, "child_entry_id": 1},
					{"op": "put", "domain": 0, "page_id": 41, "version": 101},
					{"op": "follow", "parent_entry_id": 0, "expected_domain": 0, "expected_page_id": 41}
				]
			}`),
		},
		{
			Name: "snapshot_free_page_unused",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [],
				"extents": [],
				"page_id": 2,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_retired_strictly_older_unused",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 3, "last_reachable_commit_seq": 6}],
				"extents": [],
				"page_id": 3,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_retired_exact_boundary_protected",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 4, "last_reachable_commit_seq": 7}],
				"extents": [],
				"page_id": 4,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_retired_newer_protected",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 5, "last_reachable_commit_seq": 8}],
				"extents": [],
				"page_id": 5,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_retired_boundary_live_true",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 4, "last_reachable_commit_seq": 7}],
				"extents": [],
				"page_id": 4,
				"oldest_commit": 7,
				"live": true
			}`),
		},
		{
			Name: "snapshot_pending_metadata_older_unused",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [{"start_id": 8, "count": 2, "kind": "pending_metadata_retirement", "last_reachable_commit_seq": 6}],
				"page_id": 9,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_pending_metadata_boundary_protected",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [{"start_id": 12, "count": 2, "kind": "pending_metadata_retirement", "last_reachable_commit_seq": 7}],
				"page_id": 12,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_target_metadata_export_protected",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [{"start_id": 15, "count": 1, "kind": "target_metadata", "last_reachable_commit_seq": 0}],
				"page_id": 15,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_target_metadata_live_unavailable",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [{"start_id": 15, "count": 1, "kind": "target_metadata", "last_reachable_commit_seq": 0}],
				"page_id": 15,
				"oldest_commit": 7,
				"live": true
			}`),
		},
		{
			Name: "snapshot_abandoned_append_live_unavailable",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [{"start_id": 17, "count": 1, "kind": "abandoned_append", "last_reachable_commit_seq": 0}],
				"page_id": 17,
				"oldest_commit": 7,
				"live": true
			}`),
		},
		{
			Name: "snapshot_invalid_page_below_2",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [],
				"page_id": 1,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_invalid_page_at_highwater",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [],
				"retired_pages": [],
				"extents": [],
				"page_id": 20,
				"oldest_commit": 7,
				"live": false
			}`),
		},
		{
			Name: "snapshot_oldest_commit_zero_rejected",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [],
				"extents": [],
				"page_id": 2,
				"oldest_commit": 0,
				"live": false
			}`),
		},
		{
			Name: "snapshot_inflight_acquire_blocks_all",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 3, "last_reachable_commit_seq": 1}],
				"extents": [],
				"active_pins": [{"pin_id": 1, "commit_seq": 10}],
				"in_flight_acquires": 1,
				"page_id": 3,
				"live": false
			}`),
		},
		{
			Name: "snapshot_active_pins_min_retired_older_unused",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 3, "last_reachable_commit_seq": 6}],
				"extents": [],
				"active_pins": [
					{"pin_id": 1, "commit_seq": 12},
					{"pin_id": 2, "commit_seq": 7},
					{"pin_id": 3, "commit_seq": 9}
				],
				"in_flight_acquires": 0,
				"page_id": 3,
				"live": false
			}`),
		},
		{
			Name: "snapshot_active_pins_min_retired_boundary_protected",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 4, "last_reachable_commit_seq": 7}],
				"extents": [],
				"active_pins": [
					{"pin_id": 1, "commit_seq": 12},
					{"pin_id": 2, "commit_seq": 7},
					{"pin_id": 3, "commit_seq": 9}
				],
				"in_flight_acquires": 0,
				"page_id": 4,
				"live": false
			}`),
		},
		{
			Name: "snapshot_active_pins_empty_unbounded_unused",
			Op:   "check_snapshot_unused",
			Input: json.RawMessage(`{
				"high_water": 20,
				"free_pages": [2],
				"retired_pages": [{"page_id": 4, "last_reachable_commit_seq": 7}],
				"extents": [],
				"active_pins": [],
				"in_flight_acquires": 0,
				"page_id": 4,
				"live": false
			}`),
		},
	}
}

// TestCacheSnapshotGoldenVectors is the single seed-backed entry point for
// verifying and regenerating internal/proofs/testdata/cache_snapshot_vectors.json
// via TREEDB_UPDATE_LEAN_VECTORS=1 across both run_swizzle_trace and
// check_snapshot_unused operations.
func TestCacheSnapshotGoldenVectors(t *testing.T) {
	client := OpenOracle(t)
	path, err := DefaultVectorsPath(cacheSnapshotDomain)
	if err != nil {
		t.Fatalf("resolve golden vector path: %v", err)
	}
	vectors := CheckOrUpdateVectorsAt(t, client, path, cacheSnapshotDomain, cacheSnapshotGoldenSeeds())

	var swizzleCount, snapshotCount int
	for _, v := range vectors {
		switch v.Op {
		case "run_swizzle_trace":
			swizzleCount++
		case "check_snapshot_unused":
			snapshotCount++
		}
	}
	if swizzleCount == 0 || snapshotCount == 0 {
		t.Fatalf("expected both run_swizzle_trace and check_snapshot_unused vectors, got swizzle=%d snapshot=%d", swizzleCount, snapshotCount)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %q: %v", path, err)
	}
	if info.Size() > MaxGoldenVectorFileSize {
		t.Fatalf("golden vector file %q size %d exceeds %d byte cap", path, info.Size(), MaxGoldenVectorFileSize)
	}
}

func TestCheckOrUpdateVectorsSizeCapAndAtomicPublish(t *testing.T) {
	dir := t.TempDir()
	vecPath := filepath.Join(dir, "sample_vectors.json")

	// Atomic publish creates the file cleanly with no leftover temp files.
	initial := []byte("{\"domain\":\"ping\",\"vectors\":[{\"name\":\"p0\",\"op\":\"\",\"input\":{},\"expected\":{\"lean_version\":\"v\",\"protocol\":\"treedb-lean-oracle/v1\"}}]}\n")
	if err := writeFileAtomic(vecPath, initial, 0o644); err != nil {
		t.Fatalf("writeFileAtomic: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "sample_vectors.json" {
		t.Fatalf("unexpected files after atomic write: %v", entries)
	}

	// Read-only LoadVectorFileAt succeeds even when TREEDB_UPDATE_LEAN_VECTORS=1.
	t.Setenv(EnvUpdateLeanVectors, "1")
	loaded := LoadVectorFileAt(t, nil, vecPath, "ping")
	if len(loaded) != 1 || loaded[0].Name != "p0" {
		t.Fatalf("LoadVectorFileAt returned %+v", loaded)
	}

	// Oversized regenerated output must fail BEFORE replacing vecPath.
	client := OpenOracle(t)
	if client == nil {
		return
	}
	bigVal := strings.Repeat("a", MaxGoldenVectorFileSize+1024)
	bigIn, err := json.Marshal(map[string]string{"pad": bigVal})
	if err != nil {
		t.Fatalf("marshal oversized input: %v", err)
	}
	capTB := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capTB, client, vecPath, "ping", []GoldenVector{
			{Name: "oversized_ping", Op: "", Input: bigIn},
		})
	}()
	if !capTB.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject regenerated vector file > %d bytes", MaxGoldenVectorFileSize)
	}
	gotAfter, err := os.ReadFile(vecPath)
	if err != nil {
		t.Fatalf("read preserved vector file: %v", err)
	}
	if string(gotAfter) != string(initial) {
		t.Fatalf("oversized regeneration modified existing vector file on disk")
	}
	entries, err = os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir after failed regen: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "sample_vectors.json" {
		t.Fatalf("unexpected leftover files after oversized regen rejection: %v", entries)
	}
}
