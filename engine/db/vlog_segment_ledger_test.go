package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

func TestValueLogSegmentLedger_EncodeDecode1000SegmentsUnder64KiB(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        12345,
		userRootPageID:   111,
		systemRootPageID: 222,
		incarnation:      inc,
	}

	totals := make(map[uint32]valueLogSegmentTotals, 1000)
	for i := uint32(1); i <= 1000; i++ {
		fid, err := valuelog.EncodeFileID(0, i)
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", i, err)
		}
		totals[fid] = valueLogSegmentTotals{
			liveRefs:    uint64(i * 3),
			liveBytes:   int64(i * 4096),
			liveRecords: int64(i),
			hasGrouped:  i%5 == 0,
		}
	}

	// Zero staged entries: ~31.4 KiB << 64 KiB.
	blobEmpty, ok := encodeValueLogSegmentLedger(basis, 12300, true, totals, nil)
	if !ok {
		t.Fatal("encodeValueLogSegmentLedger(0 staged) failed")
	}
	if len(blobEmpty) >= valueLogSegmentLedgerMaxDiskBytes {
		t.Fatalf("encoded 1000 segments (0 staged) = %d bytes, want < %d", len(blobEmpty), valueLogSegmentLedgerMaxDiskBytes)
	}
	gotBasis, gotMinTracked, gotLiveValid, gotTotals, gotStaged, err := decodeValueLogSegmentLedger(blobEmpty)
	if err != nil {
		t.Fatalf("decodeValueLogSegmentLedger(0 staged): %v", err)
	}
	if !gotBasis.matchesPersisted(basis) || gotMinTracked != 12300 || !gotLiveValid || len(gotStaged) != 0 || !reflect.DeepEqual(gotTotals, totals) {
		t.Fatalf("round-trip mismatch (0 staged): basis=%+v minTracked=%d liveValid=%v staged=%d totals=%d",
			gotBasis, gotMinTracked, gotLiveValid, len(gotStaged), len(gotTotals))
	}

	// 2,000 staged entries across 1,000 segments: collapses cleanly to <= 1,000 entries and < 64 KiB.
	staged := make([]valueLogSegmentLedgerStagedRetirement, 0, 2000)
	for i := uint32(1); i <= 1000; i++ {
		fid, _ := valuelog.EncodeFileID(0, i)
		staged = append(staged, valueLogSegmentLedgerStagedRetirement{
			lastReachableCommitSeq: 12340,
			fileID:                 fid,
			refs:                   1,
			bytes:                  1000,
		})
		staged = append(staged, valueLogSegmentLedgerStagedRetirement{
			lastReachableCommitSeq: 12344,
			fileID:                 fid,
			refs:                   2,
			bytes:                  2000,
		})
	}
	blobStaged, ok := encodeValueLogSegmentLedger(basis, 12340, true, totals, staged)
	if !ok {
		t.Fatal("encodeValueLogSegmentLedger(2000 staged) failed")
	}
	if len(blobStaged) >= valueLogSegmentLedgerMaxDiskBytes {
		t.Fatalf("encoded 1000 segments (collapsed staged) = %d bytes, want < %d", len(blobStaged), valueLogSegmentLedgerMaxDiskBytes)
	}
	_, _, _, gotTotals2, gotStaged2, err := decodeValueLogSegmentLedger(blobStaged)
	if err != nil {
		t.Fatalf("decodeValueLogSegmentLedger(collapsed staged): %v", err)
	}
	if len(gotStaged2) != 1000 || !reflect.DeepEqual(gotTotals2, totals) {
		t.Fatalf("collapsed staged mismatch: staged=%d want 1000", len(gotStaged2))
	}

	// Verify corruption/version/magic/leaf_vlog lane rejections.
	corrupt := append([]byte(nil), blobEmpty...)
	corrupt[len(corrupt)-1] ^= 0xff
	if _, _, _, _, _, err := decodeValueLogSegmentLedger(corrupt); !errors.Is(err, errValueLogSegmentLedger) {
		t.Fatalf("expected errValueLogSegmentLedger for bad CRC, got %v", err)
	}

	badMagic := append([]byte(nil), blobEmpty...)
	badMagic[0] = 'X'
	binary.LittleEndian.PutUint32(badMagic[len(badMagic)-4:], crc.Checksum(badMagic[:len(badMagic)-4]))
	if _, _, _, _, _, err := decodeValueLogSegmentLedger(badMagic); !errors.Is(err, errValueLogSegmentLedger) {
		t.Fatalf("expected errValueLogSegmentLedger for bad magic, got %v", err)
	}

	badVer := append([]byte(nil), blobEmpty...)
	binary.LittleEndian.PutUint32(badVer[8:12], valueLogSegmentLedgerVersion+1)
	binary.LittleEndian.PutUint32(badVer[len(badVer)-4:], crc.Checksum(badVer[:len(badVer)-4]))
	if _, _, _, _, _, err := decodeValueLogSegmentLedger(badVer); !errors.Is(err, errValueLogSegmentLedger) {
		t.Fatalf("expected errValueLogSegmentLedger for bad version, got %v", err)
	}

	// leaf_vlog lane MUST be rejected on encode/decode.
	leafFID, _ := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	mixed := map[uint32]valueLogSegmentTotals{
		leafFID: {liveRefs: 5, liveBytes: 500, liveRecords: 1},
	}
	blobMixed, ok := encodeValueLogSegmentLedger(basis, 1, true, mixed, nil)
	if !ok {
		t.Fatal("encodeValueLogSegmentLedger(mixed) failed")
	}
	_, _, _, gotMixed, _, err := decodeValueLogSegmentLedger(blobMixed)
	if err != nil {
		t.Fatalf("decodeValueLogSegmentLedger(mixed): %v", err)
	}
	if len(gotMixed) != 0 {
		t.Fatalf("leaf_vlog segment leaked into ledger: %v", gotMixed)
	}
}

func TestValueLogSegmentLedger_StagingAndRecoverableHorizon(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid1, _ := valuelog.EncodeFileID(0, 1)
	fid2, _ := valuelog.EncodeFileID(0, 2)
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        10,
		userRootPageID:   100,
		systemRootPageID: 200,
		incarnation:      inc,
	}

	l := newValueLogSegmentLedger()
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 3, liveBytes: 300, liveRecords: 3},
		fid2: {liveRefs: 1, liveBytes: 100, liveRecords: 1},
	}, true)

	// Simulate retirement of fid2 at commitSeq=11 (lastReachable=10), then commit 12.
	l.mu.Lock()
	l.stageRetirementLocked(10, fid2, 1, 100)
	delete(l.totals, fid2)
	l.basis.commitSeq = 11
	l.mu.Unlock()

	basis.commitSeq = 11
	// Uncovered older durable slot (< minTrackedHistoryCommitSeq=10) must fail closed.
	if _, _, ok := l.lookupGCLiveAndRecoverable(nil, basis, nil, 9, false, true); ok {
		t.Fatal("expected fail-closed lookup when minRecoverableCommitSeq < minTrackedHistoryCommitSeq")
	}
	// Recoverable slot at seq=10 still retains fid2 even though liveRefs dropped to 0.
	live, rec, ok := l.lookupGCLiveAndRecoverable(nil, basis, nil, 10, false, true)
	if !ok {
		t.Fatal("expected ledger lookup to succeed at seq=10")
	}
	if _, inLive := live[fid2]; inLive {
		t.Fatal("retired fid2 should not be in live set")
	}
	if _, inRec := rec[fid2]; !inRec {
		t.Fatal("retired fid2 must stay in recoverable set while slot at seq=10 exists")
	}
	// DryRun must NOT drain staged entry at seq=10 even when minRecoverable=11.
	live, rec, ok = l.lookupGCLiveAndRecoverable(nil, basis, nil, 11, false, true)
	if !ok || len(l.staged) != 1 {
		t.Fatalf("dryRun unexpectedly drained staged entries: ok=%v staged=%d", ok, len(l.staged))
	}
	if _, inRec := rec[fid2]; inRec {
		t.Fatal("fid2 should not be recoverable when minRecoverable=11 > lastReachable=10")
	}
	if _, inLive := live[fid1]; !inLive {
		t.Fatal("fid1 must stay live")
	}
	// Non-dry-run drains staged entries < 11 and advances minTrackedHistoryCommitSeq.
	if _, _, ok := l.lookupGCLiveAndRecoverable(nil, basis, nil, 11, false, false); !ok {
		t.Fatal("expected non-dry-run lookup to succeed")
	}
	l.mu.RLock()
	remaining := len(l.staged)
	minTracked := l.minTrackedHistoryCommitSeq
	l.mu.RUnlock()
	if remaining != 0 || minTracked != 11 {
		t.Fatalf("after drain: staged=%d minTracked=%d, want 0, 11", remaining, minTracked)
	}
}

func TestValueLogSegmentLedger_StagedLimitInvalidatesAfterCollapse(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        100,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	l := newValueLogSegmentLedger()
	totals := make(map[uint32]valueLogSegmentTotals, valueLogSegmentLedgerMaxStagedTotal+2)
	for i := uint32(1); i <= valueLogSegmentLedgerMaxStagedTotal+2; i++ {
		fid, err := valuelog.EncodeFileID(0, i)
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", i, err)
		}
		totals[fid] = valueLogSegmentTotals{liveRefs: 1, liveBytes: 10, liveRecords: 1}
	}
	l.seed(basis, totals, true)

	l.mu.Lock()
	defer l.mu.Unlock()
	for i := uint32(1); i <= valueLogSegmentLedgerMaxStagedTotal; i++ {
		fid, _ := valuelog.EncodeFileID(0, i)
		if !l.stageRetirementLocked(99, fid, 1, 10) {
			t.Fatalf("stageRetirementLocked unexpectedly invalidated at %d distinct segments", i)
		}
	}
	// Adding one more distinct segment forces collapse, which still leaves > limit.
	extraFID, _ := valuelog.EncodeFileID(0, valueLogSegmentLedgerMaxStagedTotal+1)
	if l.stageRetirementLocked(99, extraFID, 1, 10) {
		t.Fatal("expected stageRetirementLocked to return false when collapsed staged exceeds limit")
	}
	if l.valid || len(l.staged) != 0 {
		t.Fatalf("expected ledger invalidated after overflow, got valid=%v staged=%d", l.valid, len(l.staged))
	}
}

func TestValueLogSegmentLedger_OpenRejectsAbandonedHistorySidecar(t *testing.T) {
	dir := t.TempDir()
	openDB := func() (*DB, *rewriteWriter) {
		d, err := Open(Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		d.SetLeafPageLog(ll)
		return d, ll
	}

	d, ll := openDB()
	if err := d.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	snap := d.AcquireSnapshot()
	curBasis, ok := captureValueLogSegmentLedgerBasis(snap)
	_ = snap.Close()
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasis failed")
	}
	closeNoErr(t, ll)
	closeNoErr(t, d)

	// Plant a valid sidecar from an abandoned future commit (commitSeq+1)
	// carrying a sentinel segment ID.
	abandoned := curBasis
	abandoned.commitSeq++
	sentinelFID, _ := valuelog.EncodeFileID(0, 999)
	blob, ok := encodeValueLogSegmentLedger(abandoned, abandoned.commitSeq, true, map[uint32]valueLogSegmentTotals{
		sentinelFID: {liveRefs: 7, liveBytes: 700, liveRecords: 7},
	}, nil)
	if !ok {
		t.Fatal("encodeValueLogSegmentLedger failed")
	}
	ledgerPath := filepath.Join(dir, valueLogSegmentLedgerFileName)
	if err := os.WriteFile(ledgerPath, blob, 0o600); err != nil {
		t.Fatalf("WriteFile abandoned ledger: %v", err)
	}

	// Reopen at recovered commitSeq: Open must remove the abandoned sidecar
	// immediately before any new commit can reach commitSeq+1.
	d, ll = openDB()
	defer closeNoErr(t, d)
	defer closeNoErr(t, ll)
	if _, err := os.Stat(ledgerPath); !os.IsNotExist(err) {
		t.Fatalf("expected Open to remove abandoned history ledger %s, err=%v", ledgerPath, err)
	}
	if err := d.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Set k2: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint k2: %v", err)
	}
	snap = d.AcquireSnapshot()
	nextBasis, ok := captureValueLogSegmentLedgerBasis(snap)
	_ = snap.Close()
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasis after k2 failed")
	}
	if refs, hit := d.valueLogSegmentLedger().lookupReferencedSet(d, nextBasis); hit {
		if _, leaked := refs[sentinelFID]; leaked {
			t.Fatalf("abandoned ledger sentinel segment %d leaked after reopen!", sentinelFID)
		}
	}
}

func TestValueLogSegmentLedger_VisibleDeleteCannotUnlinkOlderDurableRootSegmentWithoutScan(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		rootPublicationFixedDelay:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	database.SetLeafPageLog(leafLog)
	t.Cleanup(func() {
		_ = leafLog.Close()
		_ = database.Close()
	})

	oldValue := bytes.Repeat([]byte("ledger-older-durable-root-value|"), 32)
	oldPtr := appendPointersInNewSegment(t, dir, 0, 1, 300_000, 1, func(int) []byte {
		return oldValue
	})[0]
	appendPointersInNewSegment(t, dir, 0, 2, 400_000, 1, func(int) []byte {
		return []byte("active-segment")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatal(err)
	}
	// Seed the ledger before writing oldPtr (commitSeq=1) so every durable
	// meta-page slot is within minTrackedHistoryCommitSeq.
	if _, err := database.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("seed CompactStoragePlan: %v", err)
	}

	b := database.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("durable"), oldPtr); err != nil {
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	durableBefore := database.durableRoot.record.CommitSeq
	if durableBefore == 0 || database.rootPublication.coordinator.Stats().VisibleCommitSeq != durableBefore {
		t.Fatalf("initial durable/visible frontier=(%d,%d), want equal non-zero frontiers", durableBefore, database.rootPublication.coordinator.Stats().VisibleCommitSeq)
	}

	releasePublisher := make(chan struct{})
	releasedPublisher := false
	release := func() {
		if !releasedPublisher {
			close(releasePublisher)
			releasedPublisher = true
		}
	}
	restoreCuts := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Root == dir && event.Point == durabilitycut.BeforePublicationSealWrite {
			<-releasePublisher
		}
		return nil
	})
	t.Cleanup(func() {
		release()
		restoreCuts()
	})

	if err := database.Delete([]byte("durable")); err != nil {
		t.Fatalf("delete durable key: %v", err)
	}
	publication := database.rootPublication.coordinator.Stats()
	if publication.VisibleCommitSeq <= durableBefore || publication.DurableCommitSeq != durableBefore {
		t.Fatalf("post-delete visible/durable frontier=(%d,%d), want visible > durable=%d", publication.VisibleCommitSeq, publication.DurableCommitSeq, durableBefore)
	}

	var scans atomic.Uint64
	restoreScanHook := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scans.Add(1)
	})
	defer restoreScanHook()

	dryRun, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run ValueLogGC: %v", err)
	}
	if scans.Load() != 0 {
		t.Fatalf("dry-run ValueLogGC unexpectedly ran %d reachability scans", scans.Load())
	}
	if dryRun.SegmentsReferenced == 0 || dryRun.SegmentsEligible != 0 || dryRun.SegmentsPending != 0 {
		t.Fatalf("dry-run GC did not retain older-root segment: %+v", dryRun)
	}

	stats, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC while older durable slot pinned: %v", err)
	}
	if scans.Load() != 0 {
		t.Fatalf("ValueLogGC unexpectedly ran %d reachability scans", scans.Load())
	}
	if stats.SegmentsReferenced == 0 || stats.SegmentsEligible != 0 || stats.SegmentsPending != 0 {
		t.Fatalf("GC did not retain older-root segment: %+v", stats)
	}
	oldPath := filepath.Join(dir, "value_vlog", "value-l0-000001.log")
	if _, err := os.Stat(oldPath); err != nil {
		t.Fatalf("ledger-backed GC unlinked segment retained by older durable root: %v", err)
	}

	release()
	restoreCuts()
	restoreCuts = func() {}
	if err := database.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Advance both durable meta-page slots past the deleted commit via an
	// ordinary Set+Checkpoint (preserving the incremental ledger, unlike raw
	// PublishSystemRootIterator which intentionally invalidates it).
	if err := database.Set([]byte("advance"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	converged, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC after durable-root advance: %v", err)
	}
	if scans.Load() != 0 {
		t.Fatalf("converged ValueLogGC unexpectedly ran %d reachability scans", scans.Load())
	}
	if converged.SegmentsDeleted == 0 || converged.BytesDeleted == 0 {
		t.Fatalf("older-root segment did not converge after durable slots advanced: %+v", converged)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("expected ledger-backed GC to unlink %s after durable slots advanced, err=%v", oldPath, err)
	}
}

func TestValueLogSegmentLedger_PersistenceVersionGuardAndNoLogWrites(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if db != nil {
			closeNoErr(t, db)
		}
	}()
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	defer func() {
		if leafLog != nil {
			_ = leafLog.Close()
		}
	}()

	if err := db.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	snap := db.AcquireSnapshot()
	basis, ok := captureValueLogSegmentLedgerBasis(snap)
	_ = snap.Close()
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasis failed")
	}

	l := db.valueLogSegmentLedger()
	fid1, _ := valuelog.EncodeFileID(0, 1)
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 1, liveBytes: 128, liveRecords: 1},
	}, true)

	logsBefore := listLogFileSizes(t, dir)
	db.persistValueLogSegmentLedger()
	logsAfter := listLogFileSizes(t, dir)
	if !reflect.DeepEqual(logsBefore, logsAfter) {
		t.Fatalf("persistValueLogSegmentLedger mutated log files:\nbefore=%v\nafter=%v", logsBefore, logsAfter)
	}
	if _, err := os.Stat(filepath.Join(dir, valueLogSegmentLedgerFileName)); err != nil {
		t.Fatalf("expected %s to exist: %v", valueLogSegmentLedgerFileName, err)
	}

	// Read-only handle must never overwrite/create ledger file.
	_ = os.Remove(filepath.Join(dir, valueLogSegmentLedgerFileName))
	ll := leafLog
	d := db
	leafLog = nil
	db = nil
	closeNoErr(t, ll)
	closeNoErr(t, d)
	ro, err := Open(Options{Dir: dir, ReadOnly: true})
	if err != nil {
		t.Fatalf("Open(ro): %v", err)
	}
	ro.persistValueLogSegmentLedger()
	_ = ro.Close()
	if _, err := os.Stat(filepath.Join(dir, valueLogSegmentLedgerFileName)); !os.IsNotExist(err) {
		t.Fatalf("read-only DB wrote ledger file: err=%v", err)
	}
}

func listLogFileSizes(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	for _, sub := range []string{ValueLogDirPath(dir), LeafLogDirPath(dir)} {
		entries, err := os.ReadDir(sub)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			info, err := e.Info()
			if err != nil {
				continue
			}
			out[filepath.Join(filepath.Base(sub), e.Name())] = info.Size()
		}
	}
	return out
}

func appendEncryptedUngroupedPointers(t *testing.T, dir string, cipher *crypto.FrameCipher, lane, seq uint32, ridBase uint64, n int, valueAt func(i int) []byte) []page.ValuePtr {
	t.Helper()
	walDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir wal: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := valuelog.SegmentPath(walDir, fileID)
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if cipher != nil {
		w.SetCipher(cipher)
	}
	ptrs := make([]page.ValuePtr, 0, n)
	for i := 0; i < n; i++ {
		ptr, err := w.Append(0, nil, ridBase+uint64(i), valueAt(i))
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		ptrs = append(ptrs, ptr)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	registerTestValueLogProducer(t, dir, path, fileID)
	return ptrs
}

func TestValueLogSegmentLedger_OuterLeafDBMatchesFullAuditAcrossChurnDropReopenAndCrash(t *testing.T) {
	dir := t.TempDir()
	ring := newTestEncryptionKeyRing(t, 1, 0x6b)

	openDB := func() (*DB, *rewriteWriter) {
		d, err := Open(Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
			EncryptionKeyRing:          ring,
			ValueLog: ValueLogOptions{
				PointerThreshold: 64,
				Compression:      ValueLogCompressionOff,
				ReadIntegrity:    IntegrityVerify,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		ll := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		ll.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		ll.cipher = d.frameCipher
		d.SetLeafPageLog(ll)
		return d, ll
	}

	assertMatchesFullScan := func(t *testing.T, d *DB, label string, expectLedgerHit bool) {
		t.Helper()
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("%s: AcquireSnapshot nil", label)
		}
		defer func() { _ = snap.Close() }()

		scanRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
			Collectors: maintenanceReachabilityValueLogRefCounts |
				maintenanceReachabilityValueLogLiveBytes |
				maintenanceReachabilityLeafGenerationTotals,
		})
		if err != nil {
			t.Fatalf("%s: maintenanceReachabilityScan: %v", label, err)
		}

		// Verify ledger state directly against the full scan.
		basis, ok := captureValueLogSegmentLedgerBasis(snap)
		if !ok {
			t.Fatalf("%s: captureValueLogSegmentLedgerBasis failed", label)
		}
		l := d.valueLogSegmentLedger()
		refs, liveBytes, _, hit := l.lookupPlanTotals(d, basis, snap.state.ValueLogSet)
		if expectLedgerHit && !hit {
			l.mu.RLock()
			t.Fatalf("%s: expected valueLogSegmentLedger hit, got miss (valid=%v liveBytesValid=%v lBasis=%+v wantBasis=%+v totals=%+v)",
				label, l.valid, l.liveBytesValid, l.basis, basis, l.totals)
			l.mu.RUnlock()
		}
		if hit {
			if !reflect.DeepEqual(refs, scanRes.valueLogReferencedSegments) {
				t.Fatalf("%s: ref set mismatch: ledger=%v scan=%v", label, refs, scanRes.valueLogReferencedSegments)
			}
			if !reflect.DeepEqual(liveBytes, scanRes.valueLogLiveBytesBySegment) {
				t.Fatalf("%s: live bytes mismatch: ledger=%v scan=%v", label, liveBytes, scanRes.valueLogLiveBytesBySegment)
			}
			l.mu.RLock()
			for fid, cnt := range scanRes.valueLogRefCounts {
				if cnt == 0 {
					continue
				}
				if got := l.totals[fid].liveRefs; got != cnt {
					l.mu.RUnlock()
					t.Fatalf("%s: file %d liveRefs=%d want %d", label, fid, got, cnt)
				}
			}
			l.mu.RUnlock()
		}

		// Verify referencedValueLogSegmentsWithSource matches too.
		trRefs, src, err := d.referencedValueLogSegmentsWithSource(context.Background())
		if err != nil {
			t.Fatalf("%s: referencedValueLogSegmentsWithSource: %v", label, err)
		}
		if expectLedgerHit && src != valueLogRefResolutionSourceTracker {
			t.Fatalf("%s: referencedValueLogSegmentsWithSource source=%v want tracker", label, src)
		}
		if !reflect.DeepEqual(trRefs, scanRes.valueLogReferencedSegments) {
			t.Fatalf("%s: tracker refs mismatch: got=%v scan=%v", label, trRefs, scanRes.valueLogReferencedSegments)
		}
	}

	d, ll := openDB()
	cipher := d.frameCipher

	// Seed 2 ordinary encrypted ungrouped value_vlog segments.
	seg1Ptrs := appendEncryptedUngroupedPointers(t, dir, cipher, 0, 1, 10_000, 60, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("seg1-val-%03d|", i)), 16)
	})
	seg2Ptrs := appendEncryptedUngroupedPointers(t, dir, cipher, 0, 2, 20_000, 40, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("seg2-val-%03d|", i)), 20)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Mixed inserts: pointers + inline values.
	b := d.NewBatch().(*Batch)
	for i := 0; i < 40; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("k/%04d", i)), seg1Ptrs[i]); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	for i := 0; i < 10; i++ {
		if err := b.Set([]byte(fmt.Sprintf("inline/%04d", i)), []byte("small")); err != nil {
			t.Fatalf("Set inline(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	// Warm both ledgers via CompactStoragePlan.
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("seed CompactStoragePlan: %v", err)
	}
	assertMatchesFullScan(t, d, "after-insert", true)

	// Overwrites (seg1 -> seg2, seg1 -> inline) + point deletes.
	b = d.NewBatch().(*Batch)
	for i := 0; i < 10; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("k/%04d", i)), seg2Ptrs[i]); err != nil {
			t.Fatalf("overwrite ptr(%d): %v", i, err)
		}
	}
	for i := 10; i < 15; i++ {
		if err := b.Set([]byte(fmt.Sprintf("k/%04d", i)), []byte("inlined")); err != nil {
			t.Fatalf("overwrite inline(%d): %v", i, err)
		}
	}
	for i := 15; i < 20; i++ {
		if err := b.Delete([]byte(fmt.Sprintf("k/%04d", i))); err != nil {
			t.Fatalf("Delete(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync churn: %v", err)
	}
	closeNoErr(t, b)
	// Encrypted valuelog frames always carry recordFlagGrouped; mutating them
	// keeps liveRefs exact (tracker hit) while failing closed on liveBytes so
	// CompactStoragePlan re-seeds exact deduplicated frame bytes via one L4 scan.
	assertMatchesFullScan(t, d, "after-overwrite-delete", false)
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("re-seed CompactStoragePlan after overwrite/delete: %v", err)
	}
	assertMatchesFullScan(t, d, "after-overwrite-delete-reseed", true)

	// Steady-state CompactStoragePlan must execute with 0 B+Tree page reads and 0 outer-leaf reads.
	var pagesVisited, outerReads atomic.Uint64
	restoreScanHook := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		pagesVisited.Add(res.counters.PagesVisited)
		outerReads.Add(uint64(res.outerLeafRecords))
	})
	planStart := time.Now()
	planStats, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true})
	planDur := time.Since(planStart)
	restoreScanHook()
	if err != nil {
		t.Fatalf("steady-state CompactStoragePlan: %v", err)
	}
	if pagesVisited.Load() != 0 || outerReads.Load() != 0 || planStats.Audit.PagesVisited != 0 || planStats.Audit.OuterLeafReads != 0 {
		t.Fatalf("expected 0 page/outer-leaf reads on ledger hit, got hook=(pages=%d outer=%d) stats=(pages=%d outer=%d)",
			pagesVisited.Load(), outerReads.Load(), planStats.Audit.PagesVisited, planStats.Audit.OuterLeafReads)
	}
	t.Logf("steady-state CompactStoragePlan (ledger hit): %s", planDur)

	// Range delete across k/0020..k/0028.
	b = d.NewBatch().(*Batch)
	if err := b.DeleteRange([]byte("k/0020"), []byte("k/0028")); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync delete range: %v", err)
	}
	closeNoErr(t, b)
	assertMatchesFullScan(t, d, "after-delete-range", false)
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("re-seed CompactStoragePlan after delete-range: %v", err)
	}
	assertMatchesFullScan(t, d, "after-delete-range-reseed", true)

	// Save a pre-rewrite snapshot root as a protected root to verify fail-closed retention.
	protSnap := d.AcquireSnapshot()
	protUserRoot := protSnap.state.RootPageID
	protSysRoot := protSnap.state.SystemRootPageID
	_ = protSnap.Close()

	// ValueLogRewriteOnline on seg1.
	if _, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{seg1Ptrs[0].FileID},
		BatchSize:     8,
	}); err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	// ProtectedRootIDs plan MUST fail closed (never omit protected root's refs/bytes).
	protPlan, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{
		DisableZeroByteValueLogCleanup:       true,
		LeafGenerationProtectedRootIDs:       []uint64{protUserRoot},
		LeafGenerationProtectedSystemRootIDs: []uint64{protSysRoot},
	})
	if err != nil {
		t.Fatalf("protected CompactStoragePlan: %v", err)
	}
	if protPlan.Audit.SharedScans == 0 {
		t.Fatal("expected ProtectedRootIDs plan to fail closed to a reachability scan")
	}

	// Re-seed via normal CompactStoragePlan and verify exact parity.
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("post-rewrite CompactStoragePlan: %v", err)
	}
	assertMatchesFullScan(t, d, "after-rewrite", true)

	// Whole-root collection add & drop: drop must invalidate ledger fail-closed.
	colMT := memtable.NewAppendOnlyWithEntryCapacity(4)
	for i := 0; i < 4; i++ {
		colMT.SetEntry([]byte(fmt.Sprintf("doc/%02d", i)), nil, seg2Ptrs[20+i], node.FlagPointer)
	}
	colMT.Freeze()
	_, _, err = d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          colMT.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish collection root: %v", err)
	}
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("re-seed after collection add: %v", err)
	}
	assertMatchesFullScan(t, d, "after-collection-add", true)

	// Drop the collection descriptor (unenumerated whole-root drop).
	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		dm := memtable.NewAppendOnlyWithEntryCapacity(1)
		dm.Delete([]byte(maintenanceTestCollectionRootKey))
		dm.Freeze()
		return dm.NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("drop collection root: %v", err)
	}
	// Whole-root drop must invalidate ledger (or match full scan after re-seed).
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		t.Fatalf("re-seed after whole-root drop: %v", err)
	}
	assertMatchesFullScan(t, d, "after-whole-root-drop", true)

	// Clean reopen: ledger must load cleanly from vlog_seg_ledger.meta with 0 scans!
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before reopen: %v", err)
	}
	closeNoErr(t, ll)
	closeNoErr(t, d)

	d, ll = openDB()
	pagesVisited.Store(0)
	outerReads.Store(0)
	restoreScanHook = setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		pagesVisited.Add(res.counters.PagesVisited)
		outerReads.Add(uint64(res.outerLeafRecords))
	})
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		restoreScanHook()
		t.Fatalf("CompactStoragePlan after clean reopen: %v", err)
	}
	restoreScanHook()
	if pagesVisited.Load() != 0 || outerReads.Load() != 0 {
		t.Fatalf("expected 0 page/outer-leaf reads after clean reopen, got pages=%d outer=%d", pagesVisited.Load(), outerReads.Load())
	}
	assertMatchesFullScan(t, d, "after-clean-reopen", true)

	// Reopened ledger must have restored the live process-local indexID so
	// subsequent commits advance incrementally instead of invalidating.
	if err := d.Set([]byte("post-reopen-key"), []byte("post-reopen-val")); err != nil {
		t.Fatalf("Set after clean reopen: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after clean reopen write: %v", err)
	}
	assertMatchesFullScan(t, d, "after-clean-reopen-write", true)

	// Simulated unclean crash recovery: corrupt vlog_seg_ledger.meta and reopen.
	closeNoErr(t, ll)
	closeNoErr(t, d)
	ledgerPath := filepath.Join(dir, valueLogSegmentLedgerFileName)
	if err := os.WriteFile(ledgerPath, []byte("corrupt-crash-garbage"), 0o600); err != nil {
		t.Fatalf("corrupt ledger file: %v", err)
	}
	d, ll = openDB()
	defer closeNoErr(t, d)
	defer closeNoErr(t, ll)

	// Must fail closed, re-seed cleanly via one scan, and then hit again!
	var crashScans atomic.Uint64
	restoreScanHook = setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		crashScans.Add(1)
	})
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{DisableZeroByteValueLogCleanup: true}); err != nil {
		restoreScanHook()
		t.Fatalf("CompactStoragePlan after crash corruption: %v", err)
	}
	restoreScanHook()
	if crashScans.Load() != 1 {
		t.Fatalf("expected exactly 1 fail-closed re-seed scan after corrupt ledger, got %d", crashScans.Load())
	}
	assertMatchesFullScan(t, d, "after-crash-reseed", true)
}

func TestValueLogSegmentLedger_GroupedSegmentKeepsRefCountsValidAndFailsClosedOnLiveBytes(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid, _ := valuelog.EncodeFileID(0, 1)
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        1,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	idx := db.idx.Load()
	basis.incarnation.indexID = idx.id

	l := db.valueLogSegmentLedger()
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid: {liveRefs: 4, liveBytes: 1000, liveRecords: 1, hasGrouped: true},
	}, true)

	// Mutating a grouped pointer while liveRefs stays > 0 must invalidate
	// liveBytesValid (fail closed for CompactStoragePlan) while keeping liveRefs
	// exact (O(segments) ValueLogGC stays valid).
	d := newValueLogRefDelta()
	d.addPtr(page.ValuePtr{FileID: fid, Offset: 128, Length: page.ValuePtrMarkGrouped(500, 1)}, -1)
	db.advanceValueLogSegmentLedgerLocked(idx, 10, 20, 11, 20, 2, d)
	releaseValueLogRefDelta(d)

	basis2 := basis
	basis2.commitSeq = 2
	basis2.userRootPageID = 11
	if _, _, _, ok := l.lookupPlanTotals(db, basis2, nil); ok {
		t.Fatal("expected lookupPlanTotals to fail closed on grouped segment live-byte mutation")
	}
	refs, ok := l.lookupReferencedSet(db, basis2)
	if !ok {
		t.Fatal("expected lookupReferencedSet to remain valid after grouped mutation")
	}
	if _, exists := refs[fid]; !exists {
		t.Fatalf("expected fid %d to remain referenced", fid)
	}
	l.mu.RLock()
	gotRefs := l.totals[fid].liveRefs
	l.mu.RUnlock()
	if gotRefs != 3 {
		t.Fatalf("liveRefs=%d want 3", gotRefs)
	}
}

func TestValueLogSegmentLedger_AliasedGroupedSubIndex0FailsClosedOnLiveBytes(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid, _ := valuelog.EncodeFileID(0, 1)
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        1,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	idx := db.idx.Load()
	basis.incarnation.indexID = idx.id

	l := db.valueLogSegmentLedger()
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid: {liveRefs: 1, liveBytes: 504, liveRecords: 1, hasGrouped: false},
	}, true)

	// Aliasing a grouped subIndex==0 pointer must fail closed on liveBytes so
	// deduplicated frame bytes are never double-counted, while keeping liveRefs exact.
	d := newValueLogRefDelta()
	d.addPtr(page.ValuePtr{FileID: fid, Offset: 128, Length: page.ValuePtrMarkGrouped(500, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 10, 20, 11, 20, 2, d)
	releaseValueLogRefDelta(d)

	basis2 := basis
	basis2.commitSeq = 2
	basis2.userRootPageID = 11
	if _, _, _, ok := l.lookupPlanTotals(db, basis2, nil); ok {
		t.Fatal("expected lookupPlanTotals to fail closed on aliased grouped subIndex==0 pointer")
	}
	l.mu.RLock()
	gotRefs := l.totals[fid].liveRefs
	l.mu.RUnlock()
	if gotRefs != 2 {
		t.Fatalf("liveRefs=%d want 2", gotRefs)
	}
}

func TestValueLogSegmentLedger_UngroupedOuterLeafTracksExactLiveBytesAcrossChurn(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid1, _ := valuelog.EncodeFileID(0, 1)
	fid2, _ := valuelog.EncodeFileID(0, 2)
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        1,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	idx := db.idx.Load()
	basis.incarnation.indexID = idx.id

	l := db.valueLogSegmentLedger()
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2, liveBytes: 1008, liveRecords: 2, hasGrouped: false},
	}, true)

	// Ungrouped pointers (!ValuePtrIsGrouped) stay exact on liveRefs, liveBytes,
	// and liveRecords across add, overwrite, and delete without any scan.
	d := newValueLogRefDelta()
	d.addPtr(page.ValuePtr{FileID: fid1, Offset: 128, Length: 500}, -1)
	d.addPtr(page.ValuePtr{FileID: fid2, Offset: 256, Length: 300}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 10, 20, 11, 20, 2, d)
	releaseValueLogRefDelta(d)

	basis2 := basis
	basis2.commitSeq = 2
	basis2.userRootPageID = 11
	refs, liveBytes, liveCopy, ok := l.lookupPlanTotals(db, basis2, nil)
	if !ok {
		t.Fatal("expected lookupPlanTotals hit on ungrouped mutation")
	}
	if len(refs) != 2 || liveBytes[fid1] != 504 || liveBytes[fid2] != 304 || liveCopy[fid1] != 500 || liveCopy[fid2] != 300 {
		t.Fatalf("unexpected ungrouped totals: refs=%v live=%v copy=%v", refs, liveBytes, liveCopy)
	}
}

func TestValueLogSegmentLedger_GroupedAppendOnlyInsertsPreserveLiveBytes(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid1, _ := valuelog.EncodeFileID(0, 1)
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        1,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	idx := db.idx.Load()
	basis.incarnation.indexID = idx.id

	l := db.valueLogSegmentLedger()
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 4, liveBytes: 504, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
	}, true)

	// Commit 2: append 3 sibling pointers in ONE new grouped frame at offset 604
	// (recordLen=400) plus 2 pointers in a second new frame at offset 1008
	// (recordLen=300). Both offsets are strictly > maxGroupedOffset(100), and
	// sibling pointers sharing the same offset must be deduplicated to 1 frame.
	d2 := newValueLogRefDelta()
	for sub := uint8(0); sub < 3; sub++ {
		d2.addPtr(page.ValuePtr{FileID: fid1, Offset: 604, Length: page.ValuePtrMarkGrouped(400, sub)}, 1)
	}
	for sub := uint8(0); sub < 2; sub++ {
		d2.addPtr(page.ValuePtr{FileID: fid1, Offset: 1008, Length: page.ValuePtrMarkGrouped(300, sub)}, 1)
	}
	db.advanceValueLogSegmentLedgerLocked(idx, 10, 20, 11, 20, 2, d2)
	releaseValueLogRefDelta(d2)

	basis2 := basis
	basis2.commitSeq = 2
	basis2.userRootPageID = 11
	refs, liveBytes, liveCopy, ok := l.lookupPlanTotals(db, basis2, nil)
	if !ok {
		t.Fatal("expected lookupPlanTotals hit after append-only grouped inserts")
	}
	// liveBytes = 504 + (400+4) + (300+4) = 1212; liveRecords = 1 + 2 = 3; liveCopy = 1212 - 4*3 = 1200.
	if len(refs) != 1 || liveBytes[fid1] != 1212 || liveCopy[fid1] != 1200 {
		t.Fatalf("unexpected grouped append totals: refs=%v live=%v copy=%v", refs, liveBytes, liveCopy)
	}

	// Commit 3: non-monotonic grouped offset (<= maxGroupedOffset 1008) must fail
	// closed for liveBytesValid while keeping liveRefs exact for ValueLogGC.
	d3 := newValueLogRefDelta()
	d3.addPtr(page.ValuePtr{FileID: fid1, Offset: 604, Length: page.ValuePtrMarkGrouped(400, 3)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 11, 20, 12, 20, 3, d3)
	releaseValueLogRefDelta(d3)

	basis3 := basis
	basis3.commitSeq = 3
	basis3.userRootPageID = 12
	if _, _, _, ok := l.lookupPlanTotals(db, basis3, nil); ok {
		t.Fatal("expected lookupPlanTotals to fail closed on non-monotonic grouped offset")
	}
	refs3, ok := l.lookupReferencedSet(db, basis3)
	if !ok || len(refs3) != 1 {
		t.Fatalf("expected lookupReferencedSet to remain valid after non-monotonic grouped add, ok=%v refs=%v", ok, refs3)
	}
}

func TestValueLogSegmentLedger_SeedAndCatchUpUnderConcurrentCommits(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid1, _ := valuelog.EncodeFileID(0, 1)
	fid2, _ := valuelog.EncodeFileID(0, 2)
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)
	idx := db.idx.Load()
	inc.indexID = idx.id

	l := db.valueLogSegmentLedger()
	finishScan := l.beginSeedScan()

	// Simulate a cold scan starting at commitSeq=5 while commits 6 and 7 arrive
	// before the scan finishes (commit 6 appends grouped frame in fid1; commit 7
	// appends a new grouped frame in fid2).
	seedBasis := valueLogSegmentLedgerBasis{
		commitSeq:        5,
		userRootPageID:   50,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	d6 := newValueLogRefDelta()
	d6.addPtr(page.ValuePtr{FileID: fid1, Offset: 500, Length: page.ValuePtrMarkGrouped(200, 0)}, 1)
	d6.addPtr(page.ValuePtr{FileID: fid1, Offset: 500, Length: page.ValuePtrMarkGrouped(200, 1)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, d6)
	releaseValueLogRefDelta(d6)

	d7 := newValueLogRefDelta()
	d7.addPtr(page.ValuePtr{FileID: fid2, Offset: 4, Length: page.ValuePtrMarkGrouped(300, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 51, 20, 52, 20, 7, d7)
	releaseValueLogRefDelta(d7)

	seeded := l.seedAndCatchUp(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		true,
		idx,
		7, 52, 20,
	)
	finishScan()
	if !seeded {
		t.Fatal("expected seedAndCatchUp to replay commits 6..7 and succeed")
	}

	basis7 := valueLogSegmentLedgerBasis{
		commitSeq:        7,
		userRootPageID:   52,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	refs, liveBytes, liveCopy, ok := l.lookupPlanTotals(db, basis7, nil)
	if !ok {
		t.Fatal("expected lookupPlanTotals hit at commitSeq=7 after seedAndCatchUp")
	}
	if len(refs) != 2 || liveBytes[fid1] != 608 || liveBytes[fid2] != 304 || liveCopy[fid1] != 600 || liveCopy[fid2] != 300 {
		t.Fatalf("unexpected caught-up totals: refs=%v live=%v copy=%v", refs, liveBytes, liveCopy)
	}

	// Verify catch-up fails closed when noteCatchupGap is recorded mid-scan.
	l.invalidate()
	finishScan2 := l.beginSeedScan()
	l.noteCatchupGap()
	if l.seedAndCatchUp(seedBasis, map[uint32]valueLogSegmentTotals{fid1: {liveRefs: 1}}, true, idx, 7, 52, 20) {
		finishScan2()
		t.Fatal("expected seedAndCatchUp to fail closed when catch-up gap occurred")
	}
	finishScan2()

	// Verify seedAndCatchUpWithRecoverable records recoverable-only segments
	// behind an older durable slot so ValueLogGC hits O(segments) immediately.
	fidOld, _ := valuelog.EncodeFileID(0, 9)
	l.invalidate()
	finishScan3 := l.beginSeedScan()
	d6r := newValueLogRefDelta()
	d6r.addPtr(page.ValuePtr{FileID: fid2, Offset: 4, Length: page.ValuePtrMarkGrouped(300, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, d6r)
	releaseValueLogRefDelta(d6r)
	seededRec := l.seedAndCatchUpWithRecoverable(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		false,
		2, // older durable slot at commitSeq=2 < seedBasis.commitSeq=5
		[]uint32{fidOld},
		idx,
		6, 51, 20,
	)
	finishScan3()
	if !seededRec {
		t.Fatal("expected seedAndCatchUpWithRecoverable to succeed")
	}
	basis6 := valueLogSegmentLedgerBasis{commitSeq: 6, userRootPageID: 51, systemRootPageID: 20, incarnation: inc}
	live, rec, ok := l.lookupGCLiveAndRecoverable(db, basis6, nil, 2, false, true)
	if !ok {
		t.Fatal("expected lookupGCLiveAndRecoverable hit with older durable slot at seq=2")
	}
	if _, hasLiveOld := live[fidOld]; hasLiveOld {
		t.Fatalf("fidOld must not appear in live set: %v", live)
	}
	if _, hasRecOld := rec[fidOld]; !hasRecOld {
		t.Fatalf("fidOld must be retained in recoverable set while minRecSeq=2: %v", rec)
	}
	// Once both durable slots advance to seq=5, fidOld (lastReachable=4) drops.
	_, recAfter, ok := l.lookupGCLiveAndRecoverable(db, basis6, nil, 5, false, false)
	if !ok {
		t.Fatal("expected lookupGCLiveAndRecoverable hit at minRecSeq=5")
	}
	if _, stillRec := recAfter[fidOld]; stillRec {
		t.Fatalf("fidOld should be reclaimable once minRecSeq=5: %v", recAfter)
	}

	// Verify extending recoverable history downward on an ALREADY liveBytesValid
	// ledger that advanced concurrently during a GC scan preserves liveBytesValid
	// and newer totals while covering the older durable slot.
	l.invalidate()
	l.seed(seedBasis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
	}, true)
	finishScan4 := l.beginSeedScan()
	d6ext := newValueLogRefDelta()
	d6ext.addPtr(page.ValuePtr{FileID: fid2, Offset: 4, Length: page.ValuePtrMarkGrouped(300, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, d6ext)
	releaseValueLogRefDelta(d6ext)
	extended := l.seedAndCatchUpWithRecoverable(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		false, // refs-only GC scan
		2,
		[]uint32{fidOld},
		idx,
		6, 51, 20,
	)
	finishScan4()
	if !extended {
		t.Fatal("expected refs-only GC scan to extend recoverable history on live-advanced ledger")
	}
	_, recExt, ok := l.lookupGCLiveAndRecoverable(db, basis6, nil, 2, false, true)
	if !ok {
		t.Fatal("expected lookupGCLiveAndRecoverable hit after live-advanced history extension")
	}
	if _, hasOld := recExt[fidOld]; !hasOld {
		t.Fatalf("expected fidOld retained in recoverable set, got %v", recExt)
	}
	_, liveBytesExt, _, okPlan := l.lookupPlanTotals(db, basis6, nil)
	if !okPlan || liveBytesExt[fid1] != 404 || liveBytesExt[fid2] != 304 {
		t.Fatalf("expected liveBytesValid and totals preserved after history extension: ok=%v bytes=%v", okPlan, liveBytesExt)
	}

	// Verify that a refs-only GC seed at the same verified live basis whose
	// recoverable-only segment list exceeds the staging cap (2048) preserves
	// the existing liveBytesValid=true ledger and exact totals instead of
	// overwriting them with a refs-only seed.
	overflowRec := make([]uint32, valueLogSegmentLedgerMaxStagedTotal+10)
	for i := range overflowRec {
		fid, err := valuelog.EncodeFileID(0, uint32(100+i))
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", i, err)
		}
		overflowRec[i] = fid
	}
	l.invalidate()
	l.seed(seedBasis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
	}, true)
	finishScan5 := l.beginSeedScan()
	seededOverflow := l.seedAndCatchUpWithRecoverable(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2},
		},
		false, // refs-only GC scan
		2,
		overflowRec,
		idx,
		seedBasis.commitSeq, seedBasis.userRootPageID, seedBasis.systemRootPageID,
	)
	finishScan5()
	if seededOverflow {
		t.Fatal("expected refs-only seed exceeding staging cap at same live basis to preserve existing ledger")
	}
	_, liveBytesKeep, _, okKeep := l.lookupPlanTotals(db, seedBasis, nil)
	if !okKeep || liveBytesKeep[fid1] != 404 {
		t.Fatalf("expected exact live-byte totals preserved when staging cap exceeded: ok=%v bytes=%v", okKeep, liveBytesKeep)
	}

	// Verify that when a concurrent commit adds >4096 distinct grouped frames
	// to one segment (exceeding the shared byte-detail budget while using only
	// 1 ordinary-segment ref entry), catch-up degrades to refs-only instead of
	// overflowing the entire chain, allowing GC catch-up to succeed while
	// marking liveBytesValid=false on replay.
	l.invalidate()
	finishScan6 := l.beginSeedScan()
	dBig := newValueLogRefDelta()
	for i := 0; i < valueLogSegmentLedgerMaxCatchupEntries+16; i++ {
		dBig.addPtr(page.ValuePtr{
			FileID: fid2,
			Offset: uint64(4 + i*64),
			Length: page.ValuePtrMarkGrouped(40, 0),
		}, 1)
	}
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, dBig)
	releaseValueLogRefDelta(dBig)
	seededRefsOnly := l.seedAndCatchUp(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		true,
		idx,
		6, 51, 20,
	)
	finishScan6()
	if !seededRefsOnly {
		t.Fatal("expected catch-up to degrade to refs-only instead of overflowing when grouped frame details exceed budget")
	}
	if _, _, _, okPlanBig := l.lookupPlanTotals(db, basis6, nil); okPlanBig {
		t.Fatal("expected liveBytesValid=false after refs-only catch-up fallback")
	}
	liveBig, _, okGCBig := l.lookupGCLiveAndRecoverable(db, basis6, nil, 6, false, false)
	if !okGCBig {
		t.Fatal("expected lookupGCLiveAndRecoverable hit after refs-only catch-up fallback")
	}
	if _, hasFid2 := liveBig[fid2]; !hasFid2 {
		t.Fatalf("expected fid2 live after refs-only catch-up replay, got %v", liveBig)
	}

	// Verify two-commit cumulative byte-detail buffer fill: commit 1 fills
	// exactly 4096 entries (1 ref + 1 byte + 4094 grouped frames), commit 2
	// adds 1 ref entry -> buffered byte details are stripped so catch-up keeps
	// both commits for GC reference replay instead of overflowing.
	l.invalidate()
	finishScan7 := l.beginSeedScan()
	dFill := newValueLogRefDelta()
	for i := 0; i < valueLogSegmentLedgerMaxCatchupEntries-2; i++ {
		dFill.addPtr(page.ValuePtr{
			FileID: fid2,
			Offset: uint64(4 + i*64),
			Length: page.ValuePtrMarkGrouped(40, 0),
		}, 1)
	}
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, dFill)
	releaseValueLogRefDelta(dFill)
	fid3, _ := valuelog.EncodeFileID(0, 3)
	dNext := newValueLogRefDelta()
	dNext.addPtr(page.ValuePtr{FileID: fid3, Offset: 4, Length: page.ValuePtrMarkGrouped(40, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 51, 20, 52, 20, 7, dNext)
	releaseValueLogRefDelta(dNext)
	seededCum := l.seedAndCatchUp(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		true,
		idx,
		7, 52, 20,
	)
	finishScan7()
	if !seededCum {
		t.Fatal("expected two-commit cumulative byte-detail overflow to strip buffered byte details and succeed for GC catch-up")
	}
	basis7Cum := valueLogSegmentLedgerBasis{commitSeq: 7, userRootPageID: 52, systemRootPageID: 20, incarnation: inc}
	if _, _, _, okPlanCum := l.lookupPlanTotals(db, basis7Cum, nil); okPlanCum {
		t.Fatal("expected liveBytesValid=false after cumulative refs-only catch-up fallback")
	}
	liveCum, _, okGCCum := l.lookupGCLiveAndRecoverable(db, basis7Cum, nil, 7, false, false)
	if !okGCCum {
		t.Fatal("expected lookupGCLiveAndRecoverable hit after cumulative refs-only catch-up fallback")
	}
	if _, hasF2 := liveCum[fid2]; !hasF2 {
		t.Fatalf("expected fid2 live after cumulative catch-up, got %v", liveCum)
	}
	if _, hasF3 := liveCum[fid3]; !hasF3 {
		t.Fatalf("expected fid3 live after cumulative catch-up, got %v", liveCum)
	}

	// HIGH regression: Audit scans at commit S=5 while GC concurrently seeds a
	// refs-only ledger at newer commit G=6 with minRecoverableCommitSeq=2,
	// staging recoverable-only segment fidOld at G-1=5 (>= S). When the audit
	// replays S=5 -> G=6 and upgrades liveBytesValid=true, fidOld MUST stay
	// protected in staged so ValueLogGC cannot delete it while minRecSeq=2.
	l.invalidate()
	finishScan8 := l.beginSeedScan()
	d6audit := newValueLogRefDelta()
	d6audit.addPtr(page.ValuePtr{FileID: fid2, Offset: 4, Length: page.ValuePtrMarkGrouped(300, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, d6audit)
	releaseValueLogRefDelta(d6audit)
	// Concurrent GC seeds refs-only ledger at G=6 with fidOld staged at G-1=5.
	gcSeedOK := l.seedAndCatchUpWithRecoverable(
		basis6,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2},
			fid2: {liveRefs: 1},
		},
		false,
		2,
		[]uint32{fidOld},
		idx,
		6, 51, 20,
	)
	if !gcSeedOK {
		finishScan8()
		t.Fatal("expected concurrent GC seed at G=6 to succeed")
	}
	// Stale audit finishes at S=5 (fidOld is absent from S=5 and from d6audit)
	// and replays S=5 -> G=6 to upgrade liveBytesValid=true.
	auditUpgradeOK := l.seedAndCatchUp(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		true,
		idx,
		6, 51, 20,
	)
	finishScan8()
	if !auditUpgradeOK {
		t.Fatal("expected stale audit replay S=5 -> G=6 to upgrade liveBytesValid cleanly")
	}
	_, recAfterUpgrade, okUpgradeGC := l.lookupGCLiveAndRecoverable(db, basis6, nil, 2, false, true)
	if !okUpgradeGC {
		t.Fatal("expected lookupGCLiveAndRecoverable hit at minRecSeq=2 after stale audit upgrade")
	}
	if _, hasOld := recAfterUpgrade[fidOld]; !hasOld {
		t.Fatalf("CRITICAL: fidOld staged at G-1=5 by concurrent GC was dropped by stale audit replay S=5 -> G=6: rec=%v", recAfterUpgrade)
	}
	_, liveBytesUp, _, okPlanUp := l.lookupPlanTotals(db, basis6, nil)
	if !okPlanUp || liveBytesUp[fid1] != 404 || liveBytesUp[fid2] != 304 {
		t.Fatalf("expected upgraded live-byte totals exact after stale audit replay: ok=%v bytes=%v", okPlanUp, liveBytesUp)
	}

	// HIGH regression: GC refs-only scan starts at S=5 where fidMid is LIVE (so
	// not in recoverableOnlyFileIDs). Commit 6 retires fidMid, then an audit
	// seeds liveBytesValid=true at G=6 (minTracked=6, so fidMid is not staged).
	// When GC's refs-only scan finishes and extends history down to minRecSeq=2,
	// it MUST replay S=5 -> G=6 so fidMid is staged (lastReachable=5) and
	// retained by ValueLogGC while minRecSeq=2, while preserving exact totals.
	fidMid, _ := valuelog.EncodeFileID(0, 11)
	l.invalidate()
	finishScan9 := l.beginSeedScan()
	dRetireMid := newValueLogRefDelta()
	dRetireMid.addPtr(page.ValuePtr{FileID: fidMid, Offset: 4, Length: page.ValuePtrMarkGrouped(200, 0)}, -1)
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, dRetireMid)
	releaseValueLogRefDelta(dRetireMid)
	// Audit seeds at G=6 with minTracked=6 (fidMid already gone at G=6).
	l.seed(basis6, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
	}, true)
	// GC refs-only scan from S=5 extends history floor down to minRecSeq=2.
	gcExtendOK := l.seedAndCatchUpWithRecoverable(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1:   {liveRefs: 2},
			fidMid: {liveRefs: 1},
		},
		false,
		2,
		[]uint32{fidOld},
		idx,
		6, 51, 20,
	)
	finishScan9()
	if !gcExtendOK {
		t.Fatal("expected GC refs-only history extension with intermediate retirement replay to succeed")
	}
	_, recMid, okGCMid := l.lookupGCLiveAndRecoverable(db, basis6, nil, 2, false, true)
	if !okGCMid {
		t.Fatal("expected lookupGCLiveAndRecoverable hit at minRecSeq=2 after GC history extension")
	}
	if _, hasMid := recMid[fidMid]; !hasMid {
		t.Fatalf("CRITICAL: fidMid retired between S=5 and G=6 was not staged during GC history extension: rec=%v", recMid)
	}
	if _, hasOld := recMid[fidOld]; !hasOld {
		t.Fatalf("expected fidOld retained in recoverable set: rec=%v", recMid)
	}
	_, liveBytesMid, _, okPlanMid := l.lookupPlanTotals(db, basis6, nil)
	if !okPlanMid || liveBytesMid[fid1] != 404 {
		t.Fatalf("expected existing liveBytesValid totals preserved after GC history extension: ok=%v bytes=%v", okPlanMid, liveBytesMid)
	}

	// Verify gap clears only the stale prefix while still recording subsequent
	// commits so a newer concurrent scan starting after the gap catches up.
	l.invalidate()
	finishOldScan := l.beginSeedScan()
	l.noteCatchupGap()
	finishNewScan := l.beginSeedScan()
	dAfterGap := newValueLogRefDelta()
	dAfterGap.addPtr(page.ValuePtr{FileID: fid2, Offset: 4, Length: page.ValuePtrMarkGrouped(300, 0)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 50, 20, 51, 20, 6, dAfterGap)
	releaseValueLogRefDelta(dAfterGap)
	newScanOK := l.seedAndCatchUp(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		true,
		idx,
		6, 51, 20,
	)
	finishNewScan()
	finishOldScan()
	if !newScanOK {
		t.Fatal("expected newer concurrent scan starting after catch-up gap to catch up cleanly")
	}

	// Verify > valueLogSegmentLedgerMaxCatchupSteps commits during beginSeedScan
	// coalesce head steps in refs-only mode without breaking contiguity, while
	// conservatively staging a segment added and retired inside the coalesced range.
	fidTransient, _ := valuelog.EncodeFileID(0, 77)
	l.invalidate()
	finishCoalesce := l.beginSeedScan()
	curUser := uint64(50)
	curSys := uint64(20)
	const totalOverrun = valueLogSegmentLedgerMaxCatchupSteps + 150
	for step := 1; step <= totalOverrun; step++ {
		seq := seedBasis.commitSeq + uint64(step)
		nextUser := curUser + 1
		d := newValueLogRefDelta()
		switch step {
		case 10:
			d.addPtr(page.ValuePtr{FileID: fidTransient, Offset: 4, Length: page.ValuePtrMarkGrouped(128, 0)}, 1)
		case 20:
			d.addPtr(page.ValuePtr{FileID: fidTransient, Offset: 4, Length: page.ValuePtrMarkGrouped(128, 0)}, -1)
		default:
			d.addPtr(page.ValuePtr{FileID: fid2, Offset: uint64(4 + step*64), Length: page.ValuePtrMarkGrouped(64, 0)}, 1)
		}
		db.advanceValueLogSegmentLedgerLocked(idx, curUser, curSys, nextUser, curSys, seq, d)
		releaseValueLogRefDelta(d)
		curUser = nextUser
	}
	endSeq := seedBasis.commitSeq + uint64(totalOverrun)
	coalescedOK := l.seedAndCatchUp(
		seedBasis,
		map[uint32]valueLogSegmentTotals{
			fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		},
		true,
		idx,
		endSeq, curUser, curSys,
	)
	finishCoalesce()
	if !coalescedOK {
		t.Fatalf("expected coalesced catch-up across %d commits (>%d max steps) to succeed", totalOverrun, valueLogSegmentLedgerMaxCatchupSteps)
	}
	endBasis := valueLogSegmentLedgerBasis{commitSeq: endSeq, userRootPageID: curUser, systemRootPageID: curSys, incarnation: inc}
	// While minRecoverableCommitSeq is inside the coalesced range (at step 15),
	// fidTransient MUST remain protected in recoverable set.
	liveMid, recMidCoalesced, okMidCoalesced := l.lookupGCLiveAndRecoverable(db, endBasis, nil, seedBasis.commitSeq+15, false, true)
	if !okMidCoalesced {
		t.Fatal("expected lookupGCLiveAndRecoverable hit after coalesced catch-up")
	}
	if _, hasTransientLive := liveMid[fidTransient]; hasTransientLive {
		t.Fatalf("fidTransient should not be live at endSeq: %v", liveMid)
	}
	if _, hasTransientRec := recMidCoalesced[fidTransient]; !hasTransientRec {
		t.Fatalf("fidTransient added+retired inside coalesced range MUST stay protected at minRecSeq=seed+15: %v", recMidCoalesced)
	}
	if _, hasF2 := liveMid[fid2]; !hasF2 {
		t.Fatalf("expected fid2 live after coalesced catch-up: %v", liveMid)
	}
	// Once minRecoverableCommitSeq reaches endSeq (strictly past the coalesced
	// range's lastReachableCommitSeq), fidTransient is cleanly reclaimable.
	_, recEndCoalesced, okEndCoalesced := l.lookupGCLiveAndRecoverable(db, endBasis, nil, endSeq, false, false)
	if !okEndCoalesced {
		t.Fatal("expected lookupGCLiveAndRecoverable hit at endSeq")
	}
	if _, hasTransientRec := recEndCoalesced[fidTransient]; hasTransientRec {
		t.Fatalf("fidTransient should drain once minRecSeq reaches endSeq: %v", recEndCoalesced)
	}

	// Verify concurrent mid-stream scan boundary preservation across >512
	// commits: Scan 1 starts at seedBasis (seq=5); commits 6..35 arrive; Scan 2
	// starts mid-stream, pins at seq=35 (needing boundary 36), and commits
	// 36..700 exceed the 512-step cap. Coalescing must preserve BOTH boundary
	// 6 and boundary 36 so Scan 2 catches up cleanly from seq=35 -> 700.
	l.invalidate()
	scan1 := l.beginSeedScanTracker()
	scan1.pinBasis(idx.id, seedBasis.commitSeq)
	curUser = uint64(50)
	curSys = uint64(20)
	var midUser, midSeq uint64
	var scan2 *valueLogSeedScanHandle
	const totalMidOverrun = valueLogSegmentLedgerMaxCatchupSteps + 200
	for step := 1; step <= totalMidOverrun; step++ {
		if step == 26 {
			// Scan 2 begins recording before capturing its snapshot at step 30.
			scan2 = l.beginSeedScanTracker()
		}
		seq := seedBasis.commitSeq + uint64(step)
		nextUser := curUser + 1
		d := newValueLogRefDelta()
		d.addPtr(page.ValuePtr{FileID: fid2, Offset: uint64(4 + step*64), Length: page.ValuePtrMarkGrouped(64, 0)}, 1)
		db.advanceValueLogSegmentLedgerLocked(idx, curUser, curSys, nextUser, curSys, seq, d)
		releaseValueLogRefDelta(d)
		curUser = nextUser
		if step == 30 {
			midSeq = seq
			midUser = curUser
			scan2.pinBasis(idx.id, midSeq)
		}
	}
	midEndSeq := seedBasis.commitSeq + uint64(totalMidOverrun)
	midBasis := valueLogSegmentLedgerBasis{commitSeq: midSeq, userRootPageID: midUser, systemRootPageID: curSys, incarnation: inc}
	scan2Totals := map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2},
		fid2: {liveRefs: 30},
	}
	if !l.seedAndCatchUp(midBasis, scan2Totals, false, idx, midEndSeq, curUser, curSys) {
		scan2.release()
		scan1.release()
		t.Fatalf("expected mid-stream Scan 2 (pinned at seq=%d) to catch up to seq=%d across coalesced >512 steps", midSeq, midEndSeq)
	}
	// Also verify Scan 1 (pinned at seedBasis) can still catch up from seq=5 -> midEndSeq
	// after invalidation while both boundaries remained intact.
	l.invalidate()
	if !l.seedAndCatchUp(seedBasis, map[uint32]valueLogSegmentTotals{fid1: {liveRefs: 2}}, false, idx, midEndSeq, curUser, curSys) {
		scan2.release()
		scan1.release()
		t.Fatalf("expected Scan 1 (pinned at seq=%d) to also catch up to seq=%d", seedBasis.commitSeq, midEndSeq)
	}
	scan2.release()
	scan1.release()

	// Verify exact byte detail is preserved in the recent catch-up suffix after
	// a step-cap overrun: old Scan 1 starts before >512 commits (coalescing the
	// head), while newer exact audit Scan 2 starts near the tail (last 3 commits)
	// and retains liveBytesValid=true after catch-up.
	l.invalidate()
	oldScan := l.beginSeedScanTracker()
	oldScan.pinBasis(idx.id, seedBasis.commitSeq)
	curUser = uint64(50)
	curSys = uint64(20)
	const suffixTotal = valueLogSegmentLedgerMaxCatchupSteps + 40
	var auditStartSeq, auditStartUser uint64
	var auditScan *valueLogSeedScanHandle
	for step := 1; step <= suffixTotal; step++ {
		seq := seedBasis.commitSeq + uint64(step)
		nextUser := curUser + 1
		d := newValueLogRefDelta()
		d.addPtr(page.ValuePtr{FileID: fid2, Offset: uint64(4 + step*64), Length: page.ValuePtrMarkGrouped(64, 0)}, 1)
		db.advanceValueLogSegmentLedgerLocked(idx, curUser, curSys, nextUser, curSys, seq, d)
		releaseValueLogRefDelta(d)
		curUser = nextUser
		if step == suffixTotal-3 {
			auditStartSeq = seq
			auditStartUser = curUser
			auditScan = l.beginSeedScanTracker()
			auditScan.pinBasis(idx.id, auditStartSeq)
		}
	}
	suffixEndSeq := seedBasis.commitSeq + uint64(suffixTotal)
	auditBasis := valueLogSegmentLedgerBasis{commitSeq: auditStartSeq, userRootPageID: auditStartUser, systemRootPageID: curSys, incarnation: inc}
	if !l.seedAndCatchUp(auditBasis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2, liveBytes: 404, liveRecords: 1, maxGroupedOffset: 100, hasGrouped: true},
		fid2: {liveRefs: uint64(suffixTotal - 3), liveBytes: int64(suffixTotal-3) * 68, liveRecords: int64(suffixTotal - 3), maxGroupedOffset: uint64(4 + (suffixTotal-3)*64), hasGrouped: true},
	}, true, idx, suffixEndSeq, curUser, curSys) {
		auditScan.release()
		oldScan.release()
		t.Fatal("expected newer exact audit scan near suffix to catch up cleanly")
	}
	suffixEndBasis := valueLogSegmentLedgerBasis{commitSeq: suffixEndSeq, userRootPageID: curUser, systemRootPageID: curSys, incarnation: inc}
	if _, liveBytesSuffix, _, okPlanSuffix := l.lookupPlanTotals(db, suffixEndBasis, nil); !okPlanSuffix || liveBytesSuffix[fid2] != int64(suffixTotal)*68 {
		auditScan.release()
		oldScan.release()
		t.Fatalf("expected newer audit seed to retain exact liveBytesValid=true after head coalescing: ok=%v got=%d want=%d", okPlanSuffix, liveBytesSuffix[fid2], int64(suffixTotal)*68)
	}
	// Old scan still catches up via refs-only coalesced head.
	l.invalidate()
	if !l.seedAndCatchUp(seedBasis, map[uint32]valueLogSegmentTotals{fid1: {liveRefs: 2}}, false, idx, suffixEndSeq, curUser, curSys) {
		auditScan.release()
		oldScan.release()
		t.Fatal("expected old scan to still catch up via coalesced head")
	}
	auditScan.release()
	oldScan.release()
}

func TestValueLogSegmentLedger_ApplyFedGroupedRetireAndAppendSameSegmentFailsClosed(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	initPtrs := appendPointersInNewSegment(t, d.Dir(), 0, 1, 80_000, 1, func(i int) []byte {
		return bytes.Repeat([]byte("grouped-retire-seed"), 16)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	fid := initPtrs[0].FileID

	// Seed two keys pointing to a grouped frame at offset 128 in fid.
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("g/1"), page.ValuePtr{FileID: fid, Offset: 128, Length: page.ValuePtrMarkGrouped(300, 0)}); err != nil {
		t.Fatalf("SetPointer g/1: %v", err)
	}
	if err := b.SetPointer([]byte("g/2"), page.ValuePtr{FileID: fid, Offset: 128, Length: page.ValuePtrMarkGrouped(300, 1)}); err != nil {
		t.Fatalf("SetPointer g/2: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync initial: %v", err)
	}
	closeNoErr(t, b)

	// Seed ledger with exact liveBytesValid=true at the current live basis.
	snap1 := d.AcquireSnapshot()
	basis, ok := captureValueLogSegmentLedgerBasis(snap1)
	_ = snap1.Close()
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasis(snap1) failed")
	}
	l := d.valueLogSegmentLedger()
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid: {liveRefs: 2, liveBytes: 304, liveRecords: 1, maxGroupedOffset: 128, hasGrouped: true},
	}, true)

	// In ONE apply-fed commit, retire g/1 (grouped removal in fid) AND append a
	// new grouped frame at a strictly higher offset (500 > 128) in the same
	// still-live segment fid. hasGroupedRetire must fail liveBytesValid closed
	// rather than taking the append-only path, while keeping liveRefs exact.
	b2 := d.NewBatch().(*Batch)
	if err := b2.Delete([]byte("g/1")); err != nil {
		t.Fatalf("Delete g/1: %v", err)
	}
	if err := b2.SetPointer([]byte("g/3"), page.ValuePtr{FileID: fid, Offset: 500, Length: page.ValuePtrMarkGrouped(200, 0)}); err != nil {
		t.Fatalf("SetPointer g/3: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("WriteSync mixed grouped retire+append: %v", err)
	}
	closeNoErr(t, b2)

	snap2 := d.AcquireSnapshot()
	basis2, ok := captureValueLogSegmentLedgerBasis(snap2)
	_ = snap2.Close()
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasis(snap2) failed")
	}
	if _, _, _, ok := l.lookupPlanTotals(d, basis2, nil); ok {
		t.Fatal("expected liveBytesValid=false after apply-fed grouped retire+append in same still-live segment")
	}
	live, _, ok := l.lookupGCLiveAndRecoverable(d, basis2, nil, basis2.commitSeq, false, false)
	if !ok {
		t.Fatal("expected lookupGCLiveAndRecoverable to remain valid after grouped retire+append")
	}
	if _, stillLive := live[fid]; !stillLive {
		t.Fatalf("expected fid=%d still live after retiring 1 and adding 1 grouped pointer, got %v", fid, live)
	}
	l.mu.Lock()
	gotRefs := l.totals[fid].liveRefs
	l.mu.Unlock()
	if gotRefs != 2 {
		t.Fatalf("expected liveRefs[%d]=2 after retiring 1 and adding 1 grouped pointer, got %d", fid, gotRefs)
	}
}

func TestValueLogRefTracker_EnabledForOuterLeafDB(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 70_000, 4, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("outer-tracker-%d|", i)), 16)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("k/%d", i)), ptr); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	// First call warms tracker via fallback scan; second call MUST serve from tracker.
	refs1, _, err := d.referencedValueLogSegmentsWithSource(context.Background())
	if err != nil {
		t.Fatalf("warm referencedValueLogSegmentsWithSource: %v", err)
	}
	refs2, src, err := d.referencedValueLogSegmentsWithSource(context.Background())
	if err != nil {
		t.Fatalf("second referencedValueLogSegmentsWithSource: %v", err)
	}
	if src != valueLogRefResolutionSourceTracker {
		t.Fatalf("expected valueLogRefResolutionSourceTracker for outer-leaf DB, got %v", src)
	}
	if !reflect.DeepEqual(refs1, refs2) {
		t.Fatalf("ref mismatch: %v vs %v", refs1, refs2)
	}
	leafFID, _ := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if _, leaked := refs2[leafFID]; leaked {
		t.Fatalf("leaf_vlog file %d leaked into referencedValueLogSegments", leafFID)
	}
}

func BenchmarkCompactStoragePlan_100KOuterLeaves_LedgerVsScan(b *testing.B) {
	targetLeaves := 100_000
	if testing.Short() {
		targetLeaves = 2_000
	}
	dir := b.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 512,
			Compression:      ValueLogCompressionOff,
		},
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	b.Cleanup(func() {
		benchmarkCloseNoErr(b, leafLog)
		benchmarkCloseNoErr(b, db)
	})

	// Seed one ordinary ungrouped value_vlog segment referenced alongside ~100K
	// outer leaves so both leafGenerationLedger and valueLogSegmentLedger run.
	vlogPtrs := appendPointersInNewSegmentBench(b, dir, 0, 1, 1, 512, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + i%23)}, 256)
	})
	if err := db.RefreshValueLogSet(); err != nil {
		b.Fatalf("RefreshValueLogSet: %v", err)
	}

	const valSize = 480
	const batchSize = 4096
	const keysPerLeafApprox = 8
	totalKeys := targetLeaves * keysPerLeafApprox
	valBuf := make([]byte, valSize)
	for i := 0; i < totalKeys; i += batchSize {
		end := i + batchSize
		if end > totalKeys {
			end = totalKeys
		}
		raw := db.NewBatch().(*Batch)
		for k := i; k < end; k++ {
			var key [16]byte
			copy(key[:], "l6b-")
			binary.BigEndian.PutUint64(key[4:12], uint64(k))
			if k < len(vlogPtrs) {
				if err := raw.SetPointer(key[:], vlogPtrs[k]); err != nil {
					_ = raw.Close()
					b.Fatalf("SetPointer(%d): %v", k, err)
				}
				continue
			}
			x := uint64(k)*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9
			for j := 0; j < len(valBuf); j += 8 {
				x ^= x << 13
				x ^= x >> 7
				x ^= x << 17
				if len(valBuf)-j >= 8 {
					binary.LittleEndian.PutUint64(valBuf[j:j+8], x)
				}
			}
			if err := raw.Set(key[:], valBuf); err != nil {
				_ = raw.Close()
				b.Fatalf("Set(%d): %v", k, err)
			}
		}
		if err := raw.Write(); err != nil {
			_ = raw.Close()
			b.Fatalf("Write: %v", err)
		}
		benchmarkCloseNoErr(b, raw)
		if (i/batchSize)%16 == 15 && end < totalKeys {
			if err := leafLog.rotateLeaf(); err != nil {
				b.Fatalf("rotateLeaf: %v", err)
			}
		}
	}
	if err := db.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}

	opts := CompactStorageOptions{
		Mode:                           CompactStorageFull,
		DisableZeroByteValueLogCleanup: true,
	}
	seedStart := time.Now()
	if _, err := db.CompactStoragePlan(context.Background(), opts); err != nil {
		b.Fatalf("seed CompactStoragePlan: %v", err)
	}
	b.Logf("seeded ledgers for ~%d outer leaves in %s", targetLeaves, time.Since(seedStart))

	b.Run("Ledger", func(b *testing.B) {
		var scans, pages, outer atomic.Uint64
		restore := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
			scans.Add(1)
			pages.Add(res.counters.PagesVisited)
			outer.Add(uint64(res.outerLeafRecords))
		})
		defer restore()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			db.rewritePlanLiveBytesMu.Lock()
			db.rewritePlanLiveBytesCache = valueLogRewriteLiveBytesCache{}
			db.rewritePlanLiveBytesMu.Unlock()
			db.clearLeafGenerationReachabilityCaches()
			b.StartTimer()
			if _, err := db.CompactStoragePlan(context.Background(), opts); err != nil {
				b.Fatalf("CompactStoragePlan(Ledger): %v", err)
			}
		}
		b.StopTimer()
		if b.N > 0 {
			b.ReportMetric(float64(scans.Load())/float64(b.N), "scans/op")
			b.ReportMetric(float64(pages.Load())/float64(b.N), "pages/op")
			b.ReportMetric(float64(outer.Load())/float64(b.N), "outer_leaf_reads/op")
		}
	})

	b.Run("FullScan", func(b *testing.B) {
		var scans, pages, outer atomic.Uint64
		restore := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
			scans.Add(1)
			pages.Add(res.counters.PagesVisited)
			outer.Add(uint64(res.outerLeafRecords))
		})
		defer restore()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			if l := db.existingLeafGenerationLedger(); l != nil {
				l.invalidate()
			}
			if l := db.existingValueLogSegmentLedger(); l != nil {
				l.invalidate()
			}
			db.rewritePlanLiveBytesMu.Lock()
			db.rewritePlanLiveBytesCache = valueLogRewriteLiveBytesCache{}
			db.rewritePlanLiveBytesMu.Unlock()
			db.clearLeafGenerationReachabilityCaches()
			b.StartTimer()
			if _, err := db.CompactStoragePlan(context.Background(), opts); err != nil {
				b.Fatalf("CompactStoragePlan(FullScan): %v", err)
			}
		}
		b.StopTimer()
		if b.N > 0 {
			b.ReportMetric(float64(scans.Load())/float64(b.N), "scans/op")
			b.ReportMetric(float64(pages.Load())/float64(b.N), "pages/op")
			b.ReportMetric(float64(outer.Load())/float64(b.N), "outer_leaf_reads/op")
		}
	})
}

func TestValueLogSegmentLedger_GroupedFrameTrackingPreservesLiveBytesAcrossRetires(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	idx := db.idx.Load()
	inc, err := captureValueLogRefIncarnation(idx)
	if err != nil {
		t.Fatalf("incarnation: %v", err)
	}
	fid1, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	fid2, err := valuelog.EncodeFileID(0, 2)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	l := db.valueLogSegmentLedger()
	seedBasis := valueLogSegmentLedgerBasis{
		commitSeq:        10,
		userRootPageID:   100,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	// Seed 2 grouped frames in fid1:
	//  - offset 100 (recordLen=400, 2 live sibling refs)
	//  - offset 600 (recordLen=300, 1 live ref)
	// Total liveBytes = (400+4) + (300+4) = 708, liveRecords = 2, liveRefs = 3.
	if ok := l.seedAndCatchUpWithDetails(
		seedBasis,
		valueLogSegmentLedgerSeed{
			totals: map[uint32]valueLogSegmentTotals{
				fid1: {liveRefs: 3, liveBytes: 708, liveRecords: 2, maxGroupedOffset: 600, hasGrouped: true},
			},
			liveBytesValid: true,
			groupedFrames: map[uint32]map[uint64]valueLogGroupedFrameLive{
				fid1: {
					100: {liveRefs: 2, recordLen: 400},
					600: {liveRefs: 1, recordLen: 300},
				},
			},
			groupedFramesValid:     true,
			nonOrdinaryRefsTracked: true,
		},
		0, nil,
		idx,
		10, 100, 20,
	); !ok {
		t.Fatal("seedAndCatchUpWithDetails failed")
	}

	// Commit 11: retire 1 of 2 sibling refs in frame offset=100.
	// Physical frame is still live (1 ref remaining), so liveBytes & liveRecords
	// must stay 708 & 2 and liveBytesValid must stay true.
	d11 := newValueLogRefDelta()
	d11.addPtr(page.ValuePtr{FileID: fid1, Offset: 100, Length: page.ValuePtrMarkGrouped(400, 0)}, -1)
	db.advanceValueLogSegmentLedgerLocked(idx, 100, 20, 101, 20, 11, d11)
	releaseValueLogRefDelta(d11)

	basis11 := valueLogSegmentLedgerBasis{commitSeq: 11, userRootPageID: 101, systemRootPageID: 20, incarnation: inc}
	_, lb11, lc11, ok11 := l.lookupPlanTotals(db, basis11, nil)
	if !ok11 {
		t.Fatal("expected lookupPlanTotals hit after partial grouped frame retirement")
	}
	if lb11[fid1] != 708 || lc11[fid1] != 700 {
		t.Fatalf("after partial grouped retire: liveBytes=%d copy=%d, want 708/700", lb11[fid1], lc11[fid1])
	}

	// Commit 12: retire the last sibling ref in frame offset=100 AND add a new
	// grouped frame in fid2 (offset=40, recordLen=250, 2 sibling refs).
	// Frame offset=100 dies -> fid1 drops to 304 bytes / 1 record; fid2 gets 254 bytes / 1 record.
	d12 := newValueLogRefDelta()
	d12.addPtr(page.ValuePtr{FileID: fid1, Offset: 100, Length: page.ValuePtrMarkGrouped(400, 1)}, -1)
	d12.addPtr(page.ValuePtr{FileID: fid2, Offset: 40, Length: page.ValuePtrMarkGrouped(250, 0)}, 1)
	d12.addPtr(page.ValuePtr{FileID: fid2, Offset: 40, Length: page.ValuePtrMarkGrouped(250, 1)}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 101, 20, 102, 20, 12, d12)
	releaseValueLogRefDelta(d12)

	basis12 := valueLogSegmentLedgerBasis{commitSeq: 12, userRootPageID: 102, systemRootPageID: 20, incarnation: inc}
	_, lb12, lc12, ok12 := l.lookupPlanTotals(db, basis12, nil)
	if !ok12 {
		t.Fatal("expected lookupPlanTotals hit after full grouped frame retirement + new grouped add")
	}
	if lb12[fid1] != 304 || lc12[fid1] != 300 {
		t.Fatalf("fid1 after frame death: liveBytes=%d copy=%d, want 304/300", lb12[fid1], lc12[fid1])
	}
	if lb12[fid2] != 254 || lc12[fid2] != 250 {
		t.Fatalf("fid2 after grouped add: liveBytes=%d copy=%d, want 254/250", lb12[fid2], lc12[fid2])
	}

	// Commit 13: retire a non-existent frame offset on fid2 (which still has
	// liveRefs == 2 > 1) -> must fail closed on liveBytesValid while keeping
	// liveRefs exact for ValueLogGC.
	d13 := newValueLogRefDelta()
	d13.addPtr(page.ValuePtr{FileID: fid2, Offset: 999, Length: page.ValuePtrMarkGrouped(100, 0)}, -1)
	db.advanceValueLogSegmentLedgerLocked(idx, 102, 20, 103, 20, 13, d13)
	releaseValueLogRefDelta(d13)

	basis13 := valueLogSegmentLedgerBasis{commitSeq: 13, userRootPageID: 103, systemRootPageID: 20, incarnation: inc}
	if _, _, _, ok13 := l.lookupPlanTotals(db, basis13, nil); ok13 {
		t.Fatal("expected fail-closed liveBytesValid=false on unknown grouped frame retirement")
	}
	if refs13, okRef := l.lookupReferencedSet(db, basis13); !okRef || len(refs13) != 2 {
		t.Fatalf("expected liveRefs exact (fid1 & fid2 live) after fail-closed grouped retire: ok=%v refs=%v", okRef, refs13)
	}
}

func TestValueLogSegmentLedger_NonOrdinaryRefsTrackingAndPersistFlag(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		IndexOuterLeavesInValueLog: true,
		DisableBackgroundPrune:     true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	idx := db.idx.Load()
	inc, err := captureValueLogRefIncarnation(idx)
	if err != nil {
		t.Fatalf("incarnation: %v", err)
	}
	ordID, err := valuelog.EncodeFileID(0, 5)
	if err != nil {
		t.Fatalf("EncodeFileID ord: %v", err)
	}
	leafLaneID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 7)
	if err != nil {
		t.Fatalf("EncodeFileID leaf: %v", err)
	}
	l := db.valueLogSegmentLedger()
	basis1 := valueLogSegmentLedgerBasis{commitSeq: 1, userRootPageID: 10, systemRootPageID: 20, incarnation: inc}
	if !l.seedAndCatchUpWithDetails(
		basis1,
		valueLogSegmentLedgerSeed{
			totals:                 map[uint32]valueLogSegmentTotals{ordID: {liveRefs: 1, liveBytes: 104, liveRecords: 1}},
			liveBytesValid:         true,
			nonOrdinaryRefsTracked: true,
		},
		0, nil,
		idx, 1, 10, 20,
	) {
		t.Fatal("seedAndCatchUpWithDetails failed")
	}
	all1, ok1 := l.lookupAllValuePtrReferencedSet(db, basis1)
	if !ok1 || len(all1) != 1 {
		t.Fatalf("lookupAllValuePtrReferencedSet=(%v, %v), want only ordID", all1, ok1)
	}
	if _, hasOrd := all1[ordID]; !hasOrd {
		t.Fatalf("expected ordID %d in all1=%v", ordID, all1)
	}

	// Persist with zero non-ordinary refs -> reload must preserve nonOrdinaryRefsTracked=true.
	blob, okEnc := encodeValueLogSegmentLedgerWithFlags(basis1, 1, true, true, map[uint32]valueLogSegmentTotals{ordID: {liveRefs: 1, liveBytes: 104, liveRecords: 1}}, nil)
	if !okEnc {
		t.Fatal("encodeValueLogSegmentLedgerWithFlags failed")
	}
	_, _, decLive, decNonOrdZero, _, _, decErr := decodeValueLogSegmentLedgerWithFlags(blob)
	if decErr != nil || !decLive || !decNonOrdZero {
		t.Fatalf("decode flags: err=%v live=%v nonOrdZero=%v", decErr, decLive, decNonOrdZero)
	}

	// Commit 2: add a reserved-lane ValuePtr -> lookupAllValuePtrReferencedSet must include it.
	d2 := newValueLogRefDelta()
	d2.addPtr(page.ValuePtr{FileID: leafLaneID, Offset: 4, Length: 64}, 1)
	db.advanceValueLogSegmentLedgerLocked(idx, 10, 20, 11, 20, 2, d2)
	releaseValueLogRefDelta(d2)
	basis2 := valueLogSegmentLedgerBasis{commitSeq: 2, userRootPageID: 11, systemRootPageID: 20, incarnation: inc}
	all2, ok2 := l.lookupAllValuePtrReferencedSet(db, basis2)
	if !ok2 {
		t.Fatal("expected lookupAllValuePtrReferencedSet hit at commit 2")
	}
	if _, hasLeaf := all2[leafLaneID]; !hasLeaf {
		t.Fatalf("expected non-ordinary leafLaneID %d in all2=%v", leafLaneID, all2)
	}

	// Commit 3: retire the reserved-lane ValuePtr -> removed cleanly.
	d3 := newValueLogRefDelta()
	d3.addPtr(page.ValuePtr{FileID: leafLaneID, Offset: 4, Length: 64}, -1)
	db.advanceValueLogSegmentLedgerLocked(idx, 11, 20, 12, 20, 3, d3)
	releaseValueLogRefDelta(d3)
	basis3 := valueLogSegmentLedgerBasis{commitSeq: 3, userRootPageID: 12, systemRootPageID: 20, incarnation: inc}
	all3, ok3 := l.lookupAllValuePtrReferencedSet(db, basis3)
	if !ok3 {
		t.Fatal("expected lookupAllValuePtrReferencedSet hit at commit 3")
	}
	if _, hasLeaf := all3[leafLaneID]; hasLeaf {
		t.Fatalf("expected non-ordinary leafLaneID %d removed from all3=%v", leafLaneID, all3)
	}
}

func appendGroupedPointersInNewSegment(t testing.TB, dir string, lane, seq uint32, ridBase uint64, n int, valueAt func(i int) []byte) []page.ValuePtr {
	t.Helper()
	walDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatalf("mkdir wal: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("encode file id lane=%d seq=%d: %v", lane, seq, err)
	}
	path := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	ptrs := make([]page.ValuePtr, 0, n)
	const groupK = 2
	for i := 0; i < n; i += groupK {
		end := i + groupK
		if end > n {
			end = n
		}
		recs := make([]valuelog.Record, 0, end-i)
		for j := i; j < end; j++ {
			recs = append(recs, valuelog.Record{
				RID:   ridBase + uint64(j),
				Value: valueAt(j),
			})
		}
		framePtrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame i=%d: %v", i, err)
		}
		ptrs = append(ptrs, framePtrs...)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	registerTestValueLogProducer(t, dir, path, fileID)
	return ptrs
}

func TestCompactStorageAudit_LedgerFastPathOnDriftedStalePolicyAndGroupedRetire(t *testing.T) {
	db, leafLog, dir := openLeafGenerationPackTestDB(t)
	_ = dir

	// Write grouped values into value_vlog segments so maintenanceReachabilityScan
	// seeds groupedFramesValid=true on the first CompactStoragePlan.
	seg1Ptrs := appendGroupedPointersInNewSegment(t, dir, 0, 1, 710_000, 6, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + i)}, 256)
	})
	seg2Ptrs := appendGroupedPointersInNewSegment(t, dir, 0, 2, 710_100, 4, func(i int) []byte {
		return bytes.Repeat([]byte{byte('A' + i)}, 256)
	})
	appendGroupedPointersInNewSegment(t, dir, 0, 3, 710_200, 2, func(i int) []byte {
		return bytes.Repeat([]byte("z"), 256)
	})
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	b := db.NewBatch().(*Batch)
	for i, ptr := range seg1Ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("g1-%02d", i)), ptr); err != nil {
			t.Fatalf("SetPointer g1-%d: %v", i, err)
		}
	}
	for i, ptr := range seg2Ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("g2-%02d", i)), ptr); err != nil {
			t.Fatalf("SetPointer g2-%d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush: %v", err)
	}

	ctx := context.Background()
	// First CompactStoragePlan seeds both ledgers including groupedFramesValid=true.
	if _, err := db.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
		t.Fatalf("seed CompactStoragePlan: %v", err)
	}
	l := db.existingValueLogSegmentLedger()
	if l == nil {
		t.Fatal("expected valueLogSegmentLedger")
	}
	l.mu.RLock()
	gfValid := l.groupedFramesValid
	noTracked := l.nonOrdinaryRefsTracked
	l.mu.RUnlock()
	if !gfValid || !noTracked {
		t.Fatalf("expected seeded groupedFramesValid=%v nonOrdinaryRefsTracked=%v both true", gfValid, noTracked)
	}

	// Delete half the keys in seg1 (retiring grouped pointers while liveRefs > 0).
	del := db.NewBatch().(*Batch)
	for i := 0; i < len(seg1Ptrs)/2; i++ {
		if err := del.Delete([]byte(fmt.Sprintf("g1-%02d", i))); err != nil {
			t.Fatalf("Delete g1-%d: %v", i, err)
		}
	}
	if err := del.WriteSync(); err != nil {
		t.Fatalf("WriteSync delete: %v", err)
	}
	closeNoErr(t, del)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush after delete: %v", err)
	}

	// Next CompactStoragePlan must hit ledger fast path (0 full reachability scans!).
	var scans atomic.Int64
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scans.Add(1)
	})
	defer restore()

	warmStats, err := db.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("warm CompactStoragePlan after grouped retire: %v", err)
	}
	if got := scans.Load(); got != 0 {
		ll := db.existingLeafGenerationLedger()
		var llValid bool
		var llBasis leafGenerationLedgerBasis
		if ll != nil {
			ll.mu.RLock()
			llValid = ll.valid
			llBasis = ll.basis
			ll.mu.RUnlock()
		}
		l.mu.RLock()
		vlValid, vlLive, vlGF, vlBasis := l.valid, l.liveBytesValid, l.groupedFramesValid, l.basis
		l.mu.RUnlock()
		st := db.state.Load()
		t.Fatalf("expected 0 reachability scans after grouped retirement, got %d (leafLedger valid=%v basis=%+v; vlogLedger valid=%v live=%v gf=%v basis=%+v; state commit=%d leafVer=%d)",
			got, llValid, llBasis, vlValid, vlLive, vlGF, vlBasis, st.CommitSeq, st.LeafGenerationStateVersion)
	}

	// Verify drifted protectedBasis uses ledger fast path ONLY when allowStale=true.
	in, err := db.acquireCompactStorageAuditInput(CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("acquireCompactStorageAuditInput: %v", err)
	}
	defer in.close()
	in.protectedBasisDrifted = true
	if _, ok := db.lookupCompactStorageAuditFromLedgers(in, false); ok {
		t.Fatal("expected lookupCompactStorageAuditFromLedgers(allowStale=false) to reject drifted basis")
	}
	if _, ok := db.lookupCompactStorageAuditFromLedgers(in, true); !ok {
		t.Fatal("expected lookupCompactStorageAuditFromLedgers(allowStale=true) to hit ledgers on drifted basis with no extra protected roots")
	}

	// Verify warm stats match a cold full scan.
	l.invalidate()
	scans.Store(0)
	coldStats, err := db.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("cold CompactStoragePlan: %v", err)
	}
	if scans.Load() == 0 {
		t.Fatal("expected cold CompactStoragePlan to run a reachability scan")
	}
	if warmStats.ValueLogRewritePlan.BytesLive != coldStats.ValueLogRewritePlan.BytesLive ||
		warmStats.ValueLogRewritePlan.BytesStale != coldStats.ValueLogRewritePlan.BytesStale {
		t.Fatalf("warm vs cold rewrite plan mismatch: warm=%+v cold=%+v", warmStats.ValueLogRewritePlan, coldStats.ValueLogRewritePlan)
	}
}

func TestValueLogSegmentLedger_GroupedFrameMapShrinkAndLockCaptureCap(t *testing.T) {
	inc := testLeafGenIncarnation()
	l := newValueLogSegmentLedger()
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        1,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	l.seedAndCatchUpWithDetails(
		basis,
		valueLogSegmentLedgerSeed{
			totals:                 map[uint32]valueLogSegmentTotals{},
			liveBytesValid:         true,
			groupedFrames:          map[uint32]map[uint64]valueLogGroupedFrameLive{},
			groupedFramesValid:     true,
			nonOrdinaryRefsTracked: true,
		},
		0, nil,
		&indexGen{id: inc.indexID}, 1, 10, 20,
	)

	// 1) Churn across 12 segments: each grows to 200 grouped frames, then
	// retires 199 leaving 1 survivor. Each sparse map must shrink so aggregate
	// retained capacity tracks the survivors (~12), not 12*200=2400.
	const (
		numSegs       = 12
		framesPerSeg  = 200
		frameRecLen   = uint32(128)
		frameByteSize = int64(frameRecLen) + 4
	)
	commitSeq := uint64(1)
	rootID := uint64(10)
	for s := uint32(1); s <= numSegs; s++ {
		fid, err := valuelog.EncodeFileID(0, s)
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", s, err)
		}
		addDelta := newValueLogRefDelta()
		for i := 0; i < framesPerSeg; i++ {
			ptr := page.ValuePtr{
				FileID: fid,
				Offset: uint64(16 + i*256),
				Length: page.ValuePtrMarkGrouped(frameRecLen, 0),
			}
			addDelta.addPtr(ptr, 1)
		}
		commitSeq++
		l.mu.Lock()
		l.applyDeltaLocked(inc.indexID, rootID, 20, rootID+1, 20, commitSeq, addDelta)
		l.mu.Unlock()
		rootID++
		releaseValueLogRefDelta(addDelta)

		retDelta := newValueLogRefDelta()
		for i := 1; i < framesPerSeg; i++ {
			ptr := page.ValuePtr{
				FileID: fid,
				Offset: uint64(16 + i*256),
				Length: page.ValuePtrMarkGrouped(frameRecLen, 0),
			}
			retDelta.addPtr(ptr, -1)
		}
		commitSeq++
		l.mu.Lock()
		l.applyDeltaLocked(inc.indexID, rootID, 20, rootID+1, 20, commitSeq, retDelta)
		l.mu.Unlock()
		rootID++
		releaseValueLogRefDelta(retDelta)
	}

	l.mu.RLock()
	if !l.valid || !l.liveBytesValid || !l.groupedFramesValid {
		l.mu.RUnlock()
		t.Fatalf("expected valid grouped ledger after churn: valid=%v live=%v gf=%v", l.valid, l.liveBytesValid, l.groupedFramesValid)
	}
	if l.groupedFramesTotal != numSegs || l.groupedFramesRetainedCap != numSegs {
		l.mu.RUnlock()
		t.Fatalf("expected shrunk groupedFramesTotal=%d retainedCap=%d, got total=%d retainedCap=%d",
			numSegs, numSegs, l.groupedFramesTotal, l.groupedFramesRetainedCap)
	}
	for s := uint32(1); s <= numSegs; s++ {
		fid, _ := valuelog.EncodeFileID(0, s)
		if got := l.totals[fid].liveBytes; got != frameByteSize {
			l.mu.RUnlock()
			t.Fatalf("seg %d liveBytes=%d want %d", s, got, frameByteSize)
		}
		if peak := l.groupedFramesPeak[fid]; peak != 1 {
			l.mu.RUnlock()
			t.Fatalf("seg %d peak=%d want 1 after shrink", s, peak)
		}
	}
	l.mu.RUnlock()

	// 2) Verify resolveMultiChunkLiveBytes caches resolved grouped segments in
	// chunkCache and defers segments exceeding MaxGroupedLockCapture to remaining.
	bigFID, err := valuelog.EncodeFileID(0, 99)
	if err != nil {
		t.Fatalf("EncodeFileID(99): %v", err)
	}
	bigFrames := make(map[uint64]valueLogGroupedFrameLive, valueLogSegmentLedgerMaxGroupedLockCapture+5)
	for i := 0; i < valueLogSegmentLedgerMaxGroupedLockCapture+5; i++ {
		bigFrames[uint64(16+i*64)] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 32}
	}
	smallFID, _ := valuelog.EncodeFileID(0, 1)
	tmpPath := filepath.Join(t.TempDir(), "value-l0-test.log")
	fObj, err := os.Create(tmpPath)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := fObj.Truncate(1 << 20); err != nil {
		_ = fObj.Close()
		t.Fatalf("Truncate: %v", err)
	}
	t.Cleanup(func() { _ = fObj.Close() })
	smallFile := &valuelog.File{ID: smallFID, Path: tmpPath, File: fObj}
	bigFile := &valuelog.File{ID: bigFID, Path: tmpPath, File: fObj}

	l.mu.Lock()
	l.totals[bigFID] = valueLogSegmentTotals{
		liveRefs:       uint64(len(bigFrames)),
		liveBytes:      int64(len(bigFrames)) * 36,
		liveRecords:    int64(len(bigFrames)),
		segmentVersion: l.bumpSegmentVersionLocked(),
		hasGrouped:     true,
	}
	l.groupedFrames[bigFID] = bigFrames
	l.groupedFramesPeak[bigFID] = len(bigFrames)
	l.groupedFramesTotal += len(bigFrames)
	l.groupedFramesRetainedCap += len(bigFrames)
	epoch := l.seedEpoch
	vers := map[uint32]uint64{
		smallFID: l.totals[smallFID].segmentVersion,
		bigFID:   l.totals[bigFID].segmentVersion,
	}
	l.mu.Unlock()

	out := make(map[valueLogChunkKey]int64)
	rem, ok := l.resolveMultiChunkLiveBytes(
		epoch,
		vers,
		map[uint32]struct{}{smallFID: {}, bigFID: {}},
		map[uint32]*valuelog.File{smallFID: smallFile, bigFID: bigFile},
		4096,
		out,
	)
	if !ok {
		t.Fatal("expected resolveMultiChunkLiveBytes ok=true")
	}
	if _, smallRem := rem[smallFID]; smallRem {
		t.Fatalf("expected smallFID resolved without remaining, rem=%v", rem)
	}
	if _, bigRem := rem[bigFID]; !bigRem {
		t.Fatalf("expected oversized bigFID (> %d frames) deferred to remaining, rem=%v", valueLogSegmentLedgerMaxGroupedLockCapture, rem)
	}
	if got := out[valueLogChunkKey{fileID: smallFID, chunkOffset: 0}]; got != frameByteSize {
		t.Fatalf("smallFID chunk 0 live=%d want %d", got, frameByteSize)
	}
	l.mu.RLock()
	_, smallCached := l.chunkCache[smallFID]
	l.mu.RUnlock()
	if !smallCached {
		t.Fatal("expected resolved smallFID grouped summary cached in chunkCache for subsequent O(1) hits")
	}
}
