package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

type maintBudgetLeafFrameKey struct {
	fileID uint32
	offset uint64
}

type maintBudgetLeafFrameSummary struct {
	outerLeaves        int
	groupedOuterLeaves int
	distinctFrames     int
	distinctFiles      int
}

func maintBudgetEncryptionKeyRing(t *testing.T, keyID uint32, fill byte) *crypto.StaticKeyRing {
	t.Helper()
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = fill ^ byte(i*17+3)
	}
	kr, err := crypto.NewSingleKeyRing(keyID, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	return kr
}

func maintBudgetCountRootLeafFrames(t *testing.T, snap *Snapshot, rootID uint64) maintBudgetLeafFrameSummary {
	t.Helper()
	frames := make(map[maintBudgetLeafFrameKey]int)
	files := make(map[uint32]struct{})
	var summary maintBudgetLeafFrameSummary

	var walk func(pageID uint64)
	walk = func(pageID uint64) {
		if pageID == 0 {
			return
		}
		data, err := snap.idx.pager.Get(pageID)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", pageID, err)
		}
		n := node.NewNodeView(data)
		if n.Type() != page.PageTypeInternal {
			return
		}
		var children []uint64
		err = n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
			summary.outerLeaves++
			if ptr.IsGrouped() {
				summary.groupedOuterLeaves++
			}
			frames[maintBudgetLeafFrameKey{fileID: ptr.FileID, offset: ptr.Offset}]++
			files[ptr.FileID] = struct{}{}
			return nil
		})
		if err != nil {
			t.Fatalf("WalkInternalChildren(%d): %v", pageID, err)
		}
		for _, childID := range children {
			walk(childID)
		}
	}
	walk(rootID)
	summary.distinctFrames = len(frames)
	summary.distinctFiles = len(files)
	return summary
}

func maintBudgetBuildAgedLeafVlogDB(t *testing.T, encrypted bool) (string, Options, uint32, int) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			ForcePointers:    true,
			ReadIntegrity:    IntegrityVerify,
		},
	}
	if encrypted {
		opts.EncryptionKeyRing = maintBudgetEncryptionKeyRing(t, 1, 0x6d)
	}

	const (
		rounds        = 4
		bandsPerRound = 4
		keysPerBand   = 250
		totalBands    = rounds * bandsPerRound
		totalKeys     = totalBands * keysPerBand
	)

	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(vlogDir): %v", err)
	}
	vlogFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogFileID), vlogFileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	vw.SetCipher(d.frameCipher)
	ptrs := make([]page.ValuePtr, totalKeys)
	for i := 0; i < totalKeys; i++ {
		val := bytes.Repeat([]byte{byte('a' + i%23)}, 128)
		ptr, err := vw.Append(0, nil, uint64(i+1), val)
		if err != nil {
			t.Fatalf("vw.Append(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	closeNoErr(t, vw)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Write disjoint interleaved key bands across multiple leaf_vlog generations:
	// round r writes bands r, r+rounds, r+2*rounds, ... so live outer leaves
	// span all generations and B-tree key order jumps repeatedly across
	// leaf_vlog files and grouped frames unless sorted/coalesced.
	idx := 0
	for r := 0; r < rounds; r++ {
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, uint32(r*10+1))
		leafLog.cipher = d.frameCipher
		leafLog.blockCompression = true
		d.SetLeafPageLog(leafLog)

		b := d.NewBatch().(*Batch)
		for bi := 0; bi < bandsPerRound; bi++ {
			band := bi*rounds + r
			for j := 0; j < keysPerBand; j++ {
				key := []byte(fmt.Sprintf("mb-b%02d-k%04d", band, j))
				if err := b.SetPointer(key, ptrs[idx]); err != nil {
					t.Fatalf("SetPointer: %v", err)
				}
				idx++
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync round %d: %v", r, err)
		}
		closeNoErr(t, b)
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
	}
	closeNoErr(t, d)

	return dir, opts, vlogFileID, totalKeys
}

func TestMaintenanceBudget_LeafScanReadAmpAndSingleDecode(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
	}{
		{name: "plaintext", encrypted: false},
		{name: "tier3_aead", encrypted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, opts, vlogFileID, totalKeys := maintBudgetBuildAgedLeafVlogDB(t, tc.encrypted)

			// Phase 1: Cold reopen + maintenanceReachabilityScan budget assertions.
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen for reachability scan: %v", err)
			}
			if err := reopened.RefreshValueLogSet(); err != nil {
				closeNoErr(t, reopened)
				t.Fatalf("RefreshValueLogSet: %v", err)
			}
			snap := reopened.AcquireSnapshot()
			if snap == nil {
				closeNoErr(t, reopened)
				t.Fatal("AcquireSnapshot returned nil")
			}
			frameSummary := maintBudgetCountRootLeafFrames(t, snap, snap.state.RootPageID)
			if frameSummary.outerLeaves < 16 {
				closeNoErr(t, snap)
				closeNoErr(t, reopened)
				t.Fatalf("expected >= 16 outer leaves in aged multi-generation fixture, got %+v", frameSummary)
			}
			if frameSummary.distinctFrames == 0 || frameSummary.distinctFiles < 2 {
				closeNoErr(t, snap)
				closeNoErr(t, reopened)
				t.Fatalf("expected multi-generation leaf_vlog frames, got %+v", frameSummary)
			}
			if frameSummary.groupedOuterLeaves == 0 || frameSummary.outerLeaves <= frameSummary.distinctFrames {
				closeNoErr(t, snap)
				closeNoErr(t, reopened)
				t.Fatalf("expected grouped leaf_vlog frames with multiple leaves per frame, got %+v", frameSummary)
			}

			beforeHits, _, _, _, beforeFallbacks := reopened.valueLogManager.MmapReadStats()
			beforeCRC := reopened.valueLogManager.ReadStats().RecordCRCChecks
			res, err := reopened.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors: maintenanceReachabilityLeafGenerationTotals |
					maintenanceReachabilityValueLogRefCounts |
					maintenanceReachabilityValueLogLiveBytes,
			})
			closeNoErr(t, snap)
			if err != nil {
				closeNoErr(t, reopened)
				t.Fatalf("maintenanceReachabilityScan: %v", err)
			}
			afterHits, _, _, _, afterFallbacks := reopened.valueLogManager.MmapReadStats()
			afterCRC := reopened.valueLogManager.ReadStats().RecordCRCChecks
			closeNoErr(t, reopened)

			deltaHits := afterHits - beforeHits
			deltaFallbacks := afterFallbacks - beforeFallbacks
			deltaTotalReads := deltaHits + deltaFallbacks
			deltaCRC := afterCRC - beforeCRC

			if res.outerLeafRecords != int64(frameSummary.outerLeaves) {
				t.Fatalf("outerLeafRecords=%d want %d", res.outerLeafRecords, frameSummary.outerLeaves)
			}
			if res.valuePointerRecords != int64(totalKeys) {
				t.Fatalf("valuePointerRecords=%d want %d", res.valuePointerRecords, totalKeys)
			}
			if got := res.valueLogRefCounts[vlogFileID]; got != uint64(totalKeys) {
				t.Fatalf("valueLogRefCounts[%d]=%d want %d", vlogFileID, got, totalKeys)
			}
			if got := res.valueLogLiveBytesBySegment[vlogFileID]; got <= 0 {
				t.Fatalf("expected positive live bytes for segment %d, got %d", vlogFileID, got)
			}
			if deltaFallbacks > uint64(frameSummary.distinctFrames) {
				t.Fatalf("maintenanceReachabilityScan ReadAt fallback amp exceeded 1x per touched grouped frame: fallbacks=%d distinctFrames=%d outerLeaves=%d",
					deltaFallbacks, frameSummary.distinctFrames, frameSummary.outerLeaves)
			}
			maxAllowedReads := uint64(2 * frameSummary.distinctFrames)
			if deltaTotalReads > maxAllowedReads {
				t.Fatalf("maintenanceReachabilityScan grouped-frame read amp exceeded 2.0x: totalReads=%d (mmapHits=%d fallbacks=%d) distinctFrames=%d outerLeaves=%d",
					deltaTotalReads, deltaHits, deltaFallbacks, frameSummary.distinctFrames, frameSummary.outerLeaves)
			}
			if deltaCRC > maxAllowedReads {
				t.Fatalf("maintenanceReachabilityScan grouped-frame CRC/decode amp exceeded 2.0x: crcChecks=%d distinctFrames=%d outerLeaves=%d",
					deltaCRC, frameSummary.distinctFrames, frameSummary.outerLeaves)
			}
			t.Logf("reachabilityScan %s: outerLeaves=%d groupedLeaves=%d distinctFrames=%d distinctFiles=%d mmapHits=%d fallbacks=%d crcChecks=%d",
				tc.name, frameSummary.outerLeaves, frameSummary.groupedOuterLeaves, frameSummary.distinctFrames, frameSummary.distinctFiles,
				deltaHits, deltaFallbacks, deltaCRC)

			// Phase 2: Cold reopen + CompactStoragePlan budget assertions.
			planDB, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen for CompactStoragePlan: %v", err)
			}
			defer closeNoErr(t, planDB)
			if err := planDB.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet(planDB): %v", err)
			}
			planDB.valueLogRefTracker.invalidate()

			beforeHits, _, _, _, beforeFallbacks = planDB.valueLogManager.MmapReadStats()
			beforeCRC = planDB.valueLogManager.ReadStats().RecordCRCChecks
			plan, err := planDB.CompactStoragePlan(context.Background(), CompactStorageOptions{})
			if err != nil {
				t.Fatalf("CompactStoragePlan: %v", err)
			}
			afterHits, _, _, _, afterFallbacks = planDB.valueLogManager.MmapReadStats()
			afterCRC = planDB.valueLogManager.ReadStats().RecordCRCChecks

			planHits := afterHits - beforeHits
			planFallbacks := afterFallbacks - beforeFallbacks
			planTotalReads := planHits + planFallbacks
			planCRC := afterCRC - beforeCRC

			if len(plan.Before) == 0 {
				t.Fatalf("CompactStoragePlan returned empty Before storage usage: %+v", plan)
			}
			if planFallbacks > uint64(frameSummary.distinctFrames) {
				t.Fatalf("CompactStoragePlan ReadAt fallback amp exceeded 1x per touched grouped frame: fallbacks=%d distinctFrames=%d outerLeaves=%d",
					planFallbacks, frameSummary.distinctFrames, frameSummary.outerLeaves)
			}
			if planTotalReads > maxAllowedReads {
				t.Fatalf("CompactStoragePlan grouped-frame read amp exceeded 2.0x: totalReads=%d (mmapHits=%d fallbacks=%d) distinctFrames=%d outerLeaves=%d",
					planTotalReads, planHits, planFallbacks, frameSummary.distinctFrames, frameSummary.outerLeaves)
			}
			if planCRC > maxAllowedReads {
				t.Fatalf("CompactStoragePlan grouped-frame CRC/decode amp exceeded 2.0x: crcChecks=%d distinctFrames=%d outerLeaves=%d",
					planCRC, frameSummary.distinctFrames, frameSummary.outerLeaves)
			}
			t.Logf("CompactStoragePlan %s: distinctFrames=%d mmapHits=%d fallbacks=%d crcChecks=%d",
				tc.name, frameSummary.distinctFrames, planHits, planFallbacks, planCRC)
		})
	}
}

func maintBudgetBuildMultiRootDB(t *testing.T) (*DB, uint32, int) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			ForcePointers:    true,
			ReadIntegrity:    IntegrityVerify,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		closeNoErr(t, d)
		t.Fatalf("MkdirAll(vlogDir): %v", err)
	}
	vlogFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		closeNoErr(t, d)
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogFileID), vlogFileID)
	if err != nil {
		closeNoErr(t, d)
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	const (
		userKeys        = 600
		collectionRoots = 4
		keysPerColRoot  = 300
		totalPtrs       = userKeys + collectionRoots*keysPerColRoot
	)
	ptrs := make([]page.ValuePtr, totalPtrs)
	for i := 0; i < totalPtrs; i++ {
		val := bytes.Repeat([]byte{byte('A' + i%26)}, 96)
		ptr, err := vw.Append(0, nil, uint64(i+1), val)
		if err != nil {
			closeNoErr(t, vw)
			closeNoErr(t, d)
			t.Fatalf("vw.Append(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	closeNoErr(t, vw)
	if err := d.RefreshValueLogSet(); err != nil {
		closeNoErr(t, d)
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.blockCompression = true
	d.SetLeafPageLog(leafLog)

	b := d.NewBatch().(*Batch)
	for i := 0; i < userKeys; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("user/%06d", i)), ptrs[i]); err != nil {
			closeNoErr(t, b)
			d.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, d)
			t.Fatalf("SetPointer user %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		closeNoErr(t, b)
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
		closeNoErr(t, d)
		t.Fatalf("WriteSync user: %v", err)
	}
	closeNoErr(t, b)

	systemDescriptors := make(map[string][]byte, collectionRoots)
	ptrIdx := userKeys
	for c := 0; c < collectionRoots; c++ {
		colPtrs := make(map[string]page.ValuePtr, keysPerColRoot)
		for j := 0; j < keysPerColRoot; j++ {
			colPtrs[fmt.Sprintf("col-%02d/k-%05d", c, j)] = ptrs[ptrIdx]
			ptrIdx++
		}
		colRootID, err := d.PublishOrderedRootIterator(0, compactStorageAuditMixedTable(t, nil, colPtrs).NewIterator(nil, nil))
		if err != nil {
			d.SetLeafPageLog(nil)
			closeNoErr(t, leafLog)
			closeNoErr(t, d)
			t.Fatalf("PublishOrderedRootIterator(%d): %v", c, err)
		}
		systemDescriptors[fmt.Sprintf("%smaint-budget-%02d", collectionRootDescriptorPrefix, c)] = encodeMaintenanceRootID(colRootID)
	}
	if _, err := d.PublishSystemRootIterator(compactStorageAuditMixedTable(t, systemDescriptors, nil).NewIterator(nil, nil)); err != nil {
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
		closeNoErr(t, d)
		t.Fatalf("PublishSystemRootIterator: %v", err)
	}

	d.SetLeafPageLog(nil)
	closeNoErr(t, leafLog)
	closeNoErr(t, d)

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen multi-root DB: %v", err)
	}
	if err := reopened.RefreshValueLogSet(); err != nil {
		closeNoErr(t, reopened)
		t.Fatalf("RefreshValueLogSet(reopened): %v", err)
	}
	return reopened, vlogFileID, totalPtrs
}

func TestMaintenanceBudget_ReachabilityScanHeapAndCacheCapped(t *testing.T) {
	d, vlogFileID, totalPtrs := maintBudgetBuildMultiRootDB(t)
	defer closeNoErr(t, d)

	// 1. Verify leafGenerationSubtreeStatsByPage is strictly capped at
	// maxLeafGenerationSubtreeStatsEntries even when flooded well past the cap
	// and followed by a cache-populating leaf-only reachability scan.
	const overflowEntries = maxLeafGenerationSubtreeStatsEntries + 1024
	for pageID := uint64(1); pageID <= overflowEntries; pageID++ {
		d.storeLeafGenerationSubtreeStats(pageID, leafGenerationSubtreeStats{
			1: {LivePages: 1, LiveBytes: page.PageSize},
		})
	}
	d.leafGenerationSubtreeStatsMu.RLock()
	cacheLenAfterFlood := len(d.leafGenerationSubtreeStatsByPage)
	d.leafGenerationSubtreeStatsMu.RUnlock()
	if cacheLenAfterFlood > maxLeafGenerationSubtreeStatsEntries {
		t.Fatalf("leafGenerationSubtreeStatsByPage=%d exceeds cap %d after flood", cacheLenAfterFlood, maxLeafGenerationSubtreeStatsEntries)
	}
	if cacheLenAfterFlood != maxLeafGenerationSubtreeStatsEntries {
		t.Fatalf("leafGenerationSubtreeStatsByPage=%d want cap %d after flood", cacheLenAfterFlood, maxLeafGenerationSubtreeStatsEntries)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	if _, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityLeafGenerationTotals,
	}); err != nil {
		t.Fatalf("leaf-only maintenanceReachabilityScan: %v", err)
	}
	d.leafGenerationSubtreeStatsMu.RLock()
	cacheLenAfterLeafScan := len(d.leafGenerationSubtreeStatsByPage)
	d.leafGenerationSubtreeStatsMu.RUnlock()
	if cacheLenAfterLeafScan > maxLeafGenerationSubtreeStatsEntries {
		t.Fatalf("leafGenerationSubtreeStatsByPage=%d exceeds cap %d after leaf scan", cacheLenAfterLeafScan, maxLeafGenerationSubtreeStatsEntries)
	}

	// 2. Clear caches and exercise streamDirect across the multi-root DB
	// (user root + system root + 4 collection descriptor roots). Verify:
	// - streamDirect walks all roots with zero per-page memo retention (MemoHits==0,
	//   leafGenerationSubtreeStatsByPage stays empty),
	// - results match protected/memo mode exactly,
	// - repeated streamDirect scans retain strictly bounded live heap memory.
	d.clearLeafGenerationReachabilityCaches()

	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	runtime.GC()
	var beforeMem runtime.MemStats
	runtime.ReadMemStats(&beforeMem)

	var directRes maintenanceReachabilityResult
	for iter := 0; iter < 4; iter++ {
		var err error
		directRes, err = d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
			Collectors: collectors,
		})
		if err != nil {
			t.Fatalf("streamDirect scan iter %d: %v", iter, err)
		}
		if directRes.counters.RootSets < 6 {
			t.Fatalf("expected multi-root scan (user+system+4 collections >= 6 roots), got RootSets=%d", directRes.counters.RootSets)
		}
		if directRes.counters.MemoHits != 0 {
			t.Fatalf("expected streamDirect scan to bypass per-page memo (MemoHits=0), got %d", directRes.counters.MemoHits)
		}
		d.leafGenerationSubtreeStatsMu.RLock()
		directCacheLen := len(d.leafGenerationSubtreeStatsByPage)
		d.leafGenerationSubtreeStatsMu.RUnlock()
		if directCacheLen != 0 {
			t.Fatalf("expected streamDirect scan not to retain leafGenerationSubtreeStatsByPage entries, got %d", directCacheLen)
		}
	}

	runtime.GC()
	var afterMem runtime.MemStats
	runtime.ReadMemStats(&afterMem)

	var retainedDelta uint64
	if afterMem.HeapAlloc > beforeMem.HeapAlloc {
		retainedDelta = afterMem.HeapAlloc - beforeMem.HeapAlloc
	}
	const maxRetainedHeapDelta = 16 << 20 // 16 MiB generous ceiling for bounded streamDirect scans
	if retainedDelta > maxRetainedHeapDelta {
		t.Fatalf("streamDirect retained heap delta=%d bytes exceeds budget %d bytes (before=%d after=%d)",
			retainedDelta, maxRetainedHeapDelta, beforeMem.HeapAlloc, afterMem.HeapAlloc)
	}

	// Parity check against the protected/memo path.
	memoRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:       collectors,
		ProtectedRootIDs: []uint64{snap.state.RootPageID},
	})
	if err != nil {
		t.Fatalf("memo maintenanceReachabilityScan: %v", err)
	}
	if directRes.valuePointerRecords != int64(totalPtrs) {
		t.Fatalf("streamDirect valuePointerRecords=%d want %d", directRes.valuePointerRecords, totalPtrs)
	}
	if directRes.outerLeafRecords != memoRes.outerLeafRecords || directRes.valuePointerRecords != memoRes.valuePointerRecords {
		t.Fatalf("direct vs memo mismatch: direct=(%d,%d) memo=(%d,%d)",
			directRes.outerLeafRecords, directRes.valuePointerRecords,
			memoRes.outerLeafRecords, memoRes.valuePointerRecords)
	}
	if d.valueLogManager != nil {
		gfcStats := d.valueLogManager.GroupedFrameCacheDetailedStats()
		if gfcStats.Stores != 0 || gfcStats.Entries != 0 || gfcStats.RetainedBytes != 0 {
			t.Fatalf("maintenanceReachabilityScan must not populate groupedFrameCache: %+v", gfcStats)
		}
	}
	if directRes.valueLogRefCounts[vlogFileID] != memoRes.valueLogRefCounts[vlogFileID] {
		t.Fatalf("valueLogRefCounts mismatch: direct=%d memo=%d",
			directRes.valueLogRefCounts[vlogFileID], memoRes.valueLogRefCounts[vlogFileID])
	}
	if directRes.valueLogLiveBytesBySegment[vlogFileID] != memoRes.valueLogLiveBytesBySegment[vlogFileID] {
		t.Fatalf("valueLogLiveBytesBySegment mismatch: direct=%d memo=%d",
			directRes.valueLogLiveBytesBySegment[vlogFileID], memoRes.valueLogLiveBytesBySegment[vlogFileID])
	}
	d.leafGenerationSubtreeStatsMu.RLock()
	finalCacheLen := len(d.leafGenerationSubtreeStatsByPage)
	d.leafGenerationSubtreeStatsMu.RUnlock()
	if finalCacheLen > maxLeafGenerationSubtreeStatsEntries {
		t.Fatalf("final leafGenerationSubtreeStatsByPage=%d exceeds cap %d", finalCacheLen, maxLeafGenerationSubtreeStatsEntries)
	}
	t.Logf("multi-root streamDirect: roots=%d outerLeaves=%d valuePtrs=%d retainedHeapDelta=%dB finalCacheLen=%d",
		directRes.counters.RootSets, directRes.outerLeafRecords, directRes.valuePointerRecords, retainedDelta, finalCacheLen)
}
