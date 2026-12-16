package db

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type countingPrefixReaderAt struct {
	base    io.ReaderAt
	calls   atomic.Int64
	maxRead atomic.Int64
	total   atomic.Int64
}

func (c *countingPrefixReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	req := int64(len(p))
	for {
		prev := c.maxRead.Load()
		if req <= prev || c.maxRead.CompareAndSwap(prev, req) {
			break
		}
	}
	n, err := c.base.ReadAt(p, off)
	c.total.Add(int64(n))
	return n, err
}

func TestLeafGenerationPlan_AutoStreamDirectOnLargeIndexMatchesCached(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	ctx := context.Background()

	// Write enough keys across 3 batches to create multiple outer-leaf pages
	// and generations so LeafGenerationPlan has real live stats to compute.
	for round := 0; round < 3; round++ {
		b := d.NewBatch()
		for i := 0; i < 400; i++ {
			key := []byte(fmt.Sprintf("k/%02d/%05d", round, i))
			val := bytes.Repeat([]byte(fmt.Sprintf("v-%02d-%05d|", round, i)), 8)
			if err := b.Set(key, val); err != nil {
				_ = b.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch: %v", err)
		}
	}

	// 1. Small-index baseline: default threshold keeps per-page subtree cache active.
	d.clearLeafGenerationReachabilityCaches()
	cachedPlan, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(cached): %v", err)
	}
	d.leafGenerationSubtreeStatsMu.RLock()
	cachedEntries := len(d.leafGenerationSubtreeStatsByPage)
	d.leafGenerationSubtreeStatsMu.RUnlock()
	if cachedEntries == 0 {
		t.Fatalf("expected small-index LeafGenerationPlan to populate leafGenerationSubtreeStatsByPage")
	}

	// 2. Large-index threshold: simulate pager.PageCount() > cache cap and
	// verify LeafGenerationPlan automatically uses streamDirect (zero retained
	// per-page subtree cache entries) while producing identical generation stats.
	d.clearLeafGenerationReachabilityCaches()
	prevLimit := leafSubtreeCacheMaxPagerPagesOverride.Swap(1)
	defer leafSubtreeCacheMaxPagerPagesOverride.Store(prevLimit)

	streamPlan, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(streamDirect): %v", err)
	}
	d.leafGenerationSubtreeStatsMu.RLock()
	streamEntries := len(d.leafGenerationSubtreeStatsByPage)
	d.leafGenerationSubtreeStatsMu.RUnlock()
	if streamEntries != 0 {
		t.Fatalf("expected large-index LeafGenerationPlan to use streamDirect with 0 subtree cache entries, got %d", streamEntries)
	}
	if !reflect.DeepEqual(streamPlan.Generations, cachedPlan.Generations) {
		t.Fatalf("streamDirect plan generations mismatch:\n got=%+v\nwant=%+v", streamPlan.Generations, cachedPlan.Generations)
	}
	if streamPlan.Admission != cachedPlan.Admission {
		t.Fatalf("streamDirect admission=%q want %q", streamPlan.Admission, cachedPlan.Admission)
	}

	// 3. Verify protected-root (!streamDirect with sorted children) matches too.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	directRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("maintenanceReachabilityScan(direct): %v", err)
	}
	protectedRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:        []uint64{snap.state.RootPageID},
		ProtectedSystemRootIDs:  []uint64{snap.state.SystemRootPageID},
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("maintenanceReachabilityScan(protected): %v", err)
	}
	if !reflect.DeepEqual(protectedRes.leafGenerationLive.Generations, directRes.leafGenerationLive.Generations) {
		t.Fatalf("protected !streamDirect generations mismatch:\n got=%+v\nwant=%+v",
			protectedRes.leafGenerationLive.Generations, directRes.leafGenerationLive.Generations)
	}
}

func TestLeafGenerationGroupedFrameInfo_UsesPrefixReadNotReadAheadWindow(t *testing.T) {
	dir := t.TempDir()
	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	segPath := fmt.Sprintf("%s/value-l%d-%06d.log", dir, rewriteLeafLogLaneID, 1)
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	records := make([]valuelog.Record, 4)
	for i := range records {
		records[i] = valuelog.Record{
			RID:   uint64(i + 1),
			Value: bytes.Repeat([]byte{byte('a' + i)}, page.PageSize),
		}
	}
	ptrs, err := w.AppendFrame(0, nil, records)
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	counter := &countingPrefixReaderAt{base: bytes.NewReader(raw)}

	mgrDir := t.TempDir()
	mgr, err := valuelog.NewManager(mgrDir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	if err := mgr.RegisterRemoteReadOnlySegment(fileID, segPath, int64(len(raw)), counter, nil); err != nil {
		t.Fatalf("RegisterRemoteReadOnlySegment: %v", err)
	}
	set := mgr.CurrentSetNoRefresh()
	defer func() { _ = mgr.Release(set) }()

	leafPtr, err := page.LeafLogPtrFromValuePtr(ptrs[0])
	if err != nil {
		t.Fatalf("LeafLogPtrFromValuePtr failed for %+v: %v", ptrs[0], err)
	}
	scan := &leafGenerationScanContext{
		snap: &Snapshot{
			snapshotBody: &snapshotBody{
				state: &DBState{ValueLogSet: set},
			},
		},
		lastFileID: fileID,
		lastFileState: &leafGenerationScanFileState{
			genID:  1,
			source: set.Files[fileID],
		},
		groupedFrames: leafGenerationGroupedFrameScanCache{max: 64},
	}

	var d DB
	info, grouped, err := d.leafGenerationGroupedFrameInfo(scan, leafPtr, 0)
	if err != nil {
		t.Fatalf("leafGenerationGroupedFrameInfo: %v", err)
	}
	if !grouped || info.k != len(records) {
		t.Fatalf("grouped=%v k=%d want true, %d", grouped, info.k, len(records))
	}
	maxWant := int64(valuelog.HeaderSize + leafGenerationMaxFramePrefixLen)
	if got := counter.maxRead.Load(); got > maxWant {
		t.Fatalf("leafGenerationGroupedFrameInfo issued %d-byte ReadAt (> prefix cap %d); must not use 128 KiB ReadAheadWindow on random header lookups", got, maxWant)
	}
	if calls := counter.calls.Load(); calls == 0 {
		t.Fatalf("expected at least 1 ReadAt call, got 0")
	}
}
