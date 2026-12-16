package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

func TestMaintenanceReachabilityScan_SortedGroupedFrameCoalescing(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
		integrity IntegrityMode
	}{
		{name: "encrypted_verify", encrypted: true, integrity: IntegrityVerify},
		{name: "encrypted_skip_checksums", encrypted: true, integrity: IntegritySkipChecksums},
		{name: "plaintext_verify", encrypted: false, integrity: IntegrityVerify},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{
				Dir:                        dir,
				Durability:                 DurabilityWALOffRelaxed,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: true,
				LeafPrefixCompression:      true,
				IndexColumnarLeaves:        true,
				IndexPackedValuePtr:        true,
				ValueLog: ValueLogOptions{
					PointerThreshold: 1,
					ForcePointers:    true,
					ReadIntegrity:    tc.integrity,
				},
			}
			if tc.encrypted {
				opts.EncryptionKeyRing = newTestEncryptionKeyRing(t, 1, 0x4b)
			}

			const (
				rounds       = 4
				keysPerRound = 400
				totalKeys    = rounds * keysPerRound
			)

			db, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}

			// Append value_vlog pointers using the DB's frameCipher so
			// encrypted mode decrypts/verifies value records cleanly too.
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
			vw.SetCipher(db.frameCipher)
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
			if err := db.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			// Interleave keys across multiple rounds and leaf_vlog segments so
			// B-tree key order jumps randomly across leaf_vlog files and grouped
			// frames unless maintenanceReachabilityScan sorts by (FileID, Offset).
			idx := 0
			for r := 0; r < rounds; r++ {
				leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
				leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, uint32(r*10+1))
				leafLog.cipher = db.frameCipher
				leafLog.blockCompression = true
				db.SetLeafPageLog(leafLog)

				b := db.NewBatch().(*Batch)
				for j := 0; j < keysPerRound; j++ {
					logicalKey := j*rounds + r
					key := []byte(fmt.Sprintf("k-%06d", logicalKey))
					if err := b.SetPointer(key, ptrs[idx]); err != nil {
						t.Fatalf("SetPointer: %v", err)
					}
					idx++
				}
				if err := b.WriteSync(); err != nil {
					t.Fatalf("WriteSync round %d: %v", r, err)
				}
				closeNoErr(t, b)
				db.SetLeafPageLog(nil)
				closeNoErr(t, leafLog)
			}
			closeNoErr(t, db)

			// Reopen with cold caches so every outer leaf must be fetched from
			// leaf_vlog during maintenanceReachabilityScan.
			reopened, err := Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer closeNoErr(t, reopened)
			if err := reopened.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			_, _, _, _, beforeFallbacks := reopened.valueLogManager.MmapReadStats()
			snap := reopened.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			res, err := reopened.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors: maintenanceReachabilityLeafGenerationTotals |
					maintenanceReachabilityValueLogRefCounts |
					maintenanceReachabilityValueLogLiveBytes,
			})
			closeNoErr(t, snap)
			if err != nil {
				t.Fatalf("maintenanceReachabilityScan: %v", err)
			}
			_, _, _, _, afterFallbacks := reopened.valueLogManager.MmapReadStats()
			deltaFallbacks := afterFallbacks - beforeFallbacks

			if res.outerLeafRecords == 0 {
				t.Fatalf("expected outerLeafRecords > 0")
			}
			if res.valuePointerRecords != totalKeys {
				t.Fatalf("valuePointerRecords=%d want %d", res.valuePointerRecords, totalKeys)
			}
			if got := res.valueLogRefCounts[vlogFileID]; got != totalKeys {
				t.Fatalf("valueLogRefCounts[%d]=%d want %d", vlogFileID, got, totalKeys)
			}
			if got := res.valueLogLiveBytesBySegment[vlogFileID]; got <= 0 {
				t.Fatalf("expected positive live bytes for value segment %d, got %d", vlogFileID, got)
			}
			if tc.encrypted && res.outerLeafRecords >= 16 && deltaFallbacks >= uint64(res.outerLeafRecords) {
				t.Fatalf("expected grouped-frame coalescing to issue fewer ReadAt fallbacks than outer leaves: fallbacks=%d outerLeaves=%d", deltaFallbacks, res.outerLeafRecords)
			}
			t.Logf("outerLeaves=%d valuePtrs=%d fallbackReadAt=%d", res.outerLeafRecords, res.valuePointerRecords, deltaFallbacks)
		})
	}
}

func TestReadUnsafeAppendBatchWithWindow_CoalescesGroupedFrames(t *testing.T) {
	dir := t.TempDir()
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 1, 64, func(i int) []byte {
		return bytes.Repeat([]byte{byte('A' + i%26)}, 512)
	})
	mgr, err := valuelog.NewManager(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer closeNoErr(t, mgr)
	set := mgr.CurrentSet()
	defer func() { _ = mgr.Release(set) }()

	var win valuelog.ReadAheadWindow
	dst := make([][]byte, len(ptrs))
	got, err := set.ReadUnsafeAppendBatchWithWindow(ptrs, dst, &win)
	if err != nil {
		t.Fatalf("ReadUnsafeAppendBatchWithWindow: %v", err)
	}
	if len(got) != len(ptrs) {
		t.Fatalf("len(got)=%d want %d", len(got), len(ptrs))
	}
	for i := range ptrs {
		want := bytes.Repeat([]byte{byte('A' + i%26)}, 512)
		if !bytes.Equal(got[i], want) {
			t.Fatalf("record %d mismatch: len=%d want %d", i, len(got[i]), len(want))
		}
	}
}

func TestCompactStoragePlan_AllowStaleAuditSnapshotSucceedsUnderConcurrentCommit(t *testing.T) {
	db, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	db.valueLogRefTracker.invalidate()

	attempts := 0
	db.compactStorageAuditBeforeRevalidate = func(attempt int) {
		attempts++
		writeCompactStorageAuditInvalidation(t, db, fmt.Sprintf("allow-stale-%d", attempt))
	}
	t.Cleanup(func() { db.compactStorageAuditBeforeRevalidate = nil })

	beforeCommit := db.currentCommitSeq()
	plan, err := db.CompactStoragePlan(context.Background(), CompactStorageOptions{
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan(AllowStaleAuditSnapshot=true) failed: %v", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts=%d want 1 (should accept pinned snapshot without wasting a retry scan)", attempts)
	}
	if db.currentCommitSeq() <= beforeCommit {
		t.Fatalf("expected concurrent commit to advance CommitSeq during scan")
	}
	if len(plan.Before) == 0 {
		t.Fatalf("expected populated storage usage in stale-snapshot plan, got %+v", plan)
	}
	assertCandidateTrackerMatchesFullScan(t, db)
}

func TestLeafGenerationSubtreeStatsCacheBounded(t *testing.T) {
	db, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	const total = maxLeafGenerationSubtreeStatsEntries + 512
	for i := uint64(1); i <= total; i++ {
		db.storeLeafGenerationSubtreeStats(i, leafGenerationSubtreeStats{
			1: {LivePages: 1, LiveBytes: 4096},
		})
	}
	db.leafGenerationSubtreeStatsMu.RLock()
	got := len(db.leafGenerationSubtreeStatsByPage)
	db.leafGenerationSubtreeStatsMu.RUnlock()
	if got != maxLeafGenerationSubtreeStatsEntries {
		t.Fatalf("leafGenerationSubtreeStatsByPage len=%d want %d", got, maxLeafGenerationSubtreeStatsEntries)
	}
}

func TestMaintenanceReachabilityScan_DirectStreamMatchesProtectedMemo(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		EncryptionKeyRing:          newTestEncryptionKeyRing(t, 1, 0x5c),
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
			ForcePointers:    true,
			ReadIntegrity:    IntegrityVerify,
		},
	}
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	vlogFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogFileID), vlogFileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	vw.SetCipher(db.frameCipher)
	const totalKeys = 1200
	ptrs := make([]page.ValuePtr, totalKeys)
	for i := 0; i < totalKeys; i++ {
		p, err := vw.Append(0, nil, uint64(i+1), bytes.Repeat([]byte{byte('a' + i%23)}, 128))
		if err != nil {
			t.Fatalf("vw.Append: %v", err)
		}
		ptrs[i] = p
	}
	closeNoErr(t, vw)
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 1)
	leafLog.cipher = db.frameCipher
	leafLog.blockCompression = true
	db.SetLeafPageLog(leafLog)
	b := db.NewBatch().(*Batch)
	for i := 0; i < totalKeys; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("k-%06d", i)), ptrs[i]); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	db.SetLeafPageLog(nil)
	closeNoErr(t, leafLog)
	closeNoErr(t, db)

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer closeNoErr(t, reopened)
	if err := reopened.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	snap := reopened.AcquireSnapshot()
	defer closeNoErr(t, snap)
	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	// Direct streaming path (no protected roots).
	directRes, err := reopened.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: collectors,
	})
	if err != nil {
		t.Fatalf("direct scan: %v", err)
	}
	// Protected/memo path (passing current RootPageID as a protected root forces sharedSubtrees=true).
	memoRes, err := reopened.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:       collectors,
		ProtectedRootIDs: []uint64{snap.state.RootPageID},
	})
	if err != nil {
		t.Fatalf("memo scan: %v", err)
	}

	if directRes.outerLeafRecords != memoRes.outerLeafRecords || directRes.valuePointerRecords != memoRes.valuePointerRecords {
		t.Fatalf("counts mismatch: direct=(%d,%d) memo=(%d,%d)",
			directRes.outerLeafRecords, directRes.valuePointerRecords,
			memoRes.outerLeafRecords, memoRes.valuePointerRecords)
	}
	if directRes.valueLogRefCounts[vlogFileID] != memoRes.valueLogRefCounts[vlogFileID] {
		t.Fatalf("refcounts mismatch: direct=%d memo=%d", directRes.valueLogRefCounts[vlogFileID], memoRes.valueLogRefCounts[vlogFileID])
	}
	if directRes.valueLogLiveBytesBySegment[vlogFileID] != memoRes.valueLogLiveBytesBySegment[vlogFileID] {
		t.Fatalf("live bytes mismatch: direct=%d memo=%d", directRes.valueLogLiveBytesBySegment[vlogFileID], memoRes.valueLogLiveBytesBySegment[vlogFileID])
	}
	if len(directRes.leafGenerationLive.Generations) != len(memoRes.leafGenerationLive.Generations) {
		t.Fatalf("leafGenerationLive len mismatch: direct=%+v memo=%+v", directRes.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations)
	}
	for genID, want := range memoRes.leafGenerationLive.Generations {
		if got := directRes.leafGenerationLive.Generations[genID]; got != want {
			t.Fatalf("gen %d totals mismatch: direct=%+v memo=%+v", genID, got, want)
		}
	}
}
