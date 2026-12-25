package db

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

func disableLeafGenerationLedgerForTest(t *testing.T, db *DB) {
	t.Helper()
	l := db.leafGenerationLedger()
	if l == nil {
		return
	}
	prev := l.disabled.Swap(true)
	l.invalidate()
	t.Cleanup(func() { l.disabled.Store(prev) })
}

func testLeafGenIncarnation() valueLogRefIncarnation {
	var oid [16]byte
	oid[0] = 1
	return valueLogRefIncarnation{
		indexID: 7,
		data: rootpublication.StableIdentity{
			Platform:   "linux",
			VolumeID:   42,
			ObjectID:   oid,
			Generation: 99,
		},
	}
}

func TestLeafGenerationLedger_EncodeDecode1000GenerationsUnder64KiB(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := leafGenerationLedgerBasis{
		commitSeq:                  12345,
		userRootPageID:             111,
		systemRootPageID:           222,
		leafGenerationStateVersion: 33,
		manifestRevision:           44,
		incarnation:                inc,
	}

	totals := make(map[uint64]leafGenerationLiveTotals, 1000)
	for g := uint64(1); g <= 1000; g++ {
		totals[g] = leafGenerationLiveTotals{
			LivePages: int(g),
			LiveBytes: int64(g * 4096),
		}
	}

	// Zero staged entries: ~24 KiB << 64 KiB.
	blobEmpty, ok := encodeLeafGenerationLedger(basis, 12300, totals, nil)
	if !ok {
		t.Fatal("encodeLeafGenerationLedger(0 staged) failed")
	}
	if len(blobEmpty) >= leafGenerationLedgerMaxDiskBytes {
		t.Fatalf("encoded 1000 gens (0 staged) = %d bytes, want < %d", len(blobEmpty), leafGenerationLedgerMaxDiskBytes)
	}
	gotBasis, gotMinTracked, gotTotals, gotStaged, err := decodeLeafGenerationLedger(blobEmpty)
	if err != nil {
		t.Fatalf("decodeLeafGenerationLedger(0 staged): %v", err)
	}
	if !gotBasis.matchesPersisted(basis) || gotMinTracked != 12300 || len(gotStaged) != 0 || !reflect.DeepEqual(gotTotals, totals) {
		t.Fatalf("round-trip mismatch (0 staged): basis=%+v minTracked=%d staged=%d totals=%d", gotBasis, gotMinTracked, len(gotStaged), len(gotTotals))
	}

	// 2,000 staged entries across 1,000 gens: collapses cleanly to <= 1,000 entries and < 64 KiB.
	staged := make([]leafGenerationLedgerStagedRetirement, 0, 2000)
	for g := uint64(1); g <= 1000; g++ {
		staged = append(staged, leafGenerationLedgerStagedRetirement{
			lastReachableCommitSeq: 12340,
			genID:                  g,
			pages:                  1,
			bytes:                  1000,
		})
		staged = append(staged, leafGenerationLedgerStagedRetirement{
			lastReachableCommitSeq: 12344,
			genID:                  g,
			pages:                  2,
			bytes:                  2000,
		})
	}
	blobStaged, ok := encodeLeafGenerationLedger(basis, 12340, totals, staged)
	if !ok {
		t.Fatal("encodeLeafGenerationLedger(2000 staged) failed")
	}
	if len(blobStaged) >= leafGenerationLedgerMaxDiskBytes {
		t.Fatalf("encoded 1000 gens (2000 staged) = %d bytes, want < %d", len(blobStaged), leafGenerationLedgerMaxDiskBytes)
	}
	_, _, gotTotals2, gotStaged2, err := decodeLeafGenerationLedger(blobStaged)
	if err != nil {
		t.Fatalf("decodeLeafGenerationLedger(2000 staged): %v", err)
	}
	if !reflect.DeepEqual(gotTotals2, totals) || len(gotStaged2) != 1000 {
		t.Fatalf("collapsed round-trip mismatch: totals=%d staged=%d want 1000", len(gotTotals2), len(gotStaged2))
	}
	for _, s := range gotStaged2 {
		if s.lastReachableCommitSeq != 12344 || s.pages != 3 || s.bytes != 3000 {
			t.Fatalf("unexpected collapsed staged entry %+v", s)
		}
	}

	// Fail-closed corruption checks.
	corrupt := append([]byte(nil), blobEmpty...)
	corrupt[len(corrupt)/2] ^= 0x01
	if _, _, _, _, err := decodeLeafGenerationLedger(corrupt); err == nil {
		t.Fatal("expected CRC failure on bit-flipped ledger")
	}
	if _, _, _, _, err := decodeLeafGenerationLedger(blobEmpty[:len(blobEmpty)-5]); err == nil {
		t.Fatal("expected failure on truncated ledger")
	}
	badMagic := append([]byte(nil), blobEmpty...)
	badMagic[0] ^= 0xFF
	if _, _, _, _, err := decodeLeafGenerationLedger(badMagic); err == nil {
		t.Fatal("expected failure on bad magic")
	}
}

func TestLeafGenerationLedger_RecoverableHorizonStagingAndDrain(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := leafGenerationLedgerBasis{
		commitSeq:                  10,
		userRootPageID:             1,
		systemRootPageID:           2,
		leafGenerationStateVersion: 1,
		manifestRevision:           1,
		incarnation:                inc,
	}
	view := &leafGenerationView{
		CurrentGenerationID: 2,
		Generations: map[uint64]leafGenerationViewGeneration{
			1: {State: leafGenerationStateSealed},
			2: {State: leafGenerationStateWritable},
		},
	}

	l := newLeafGenerationLedger()
	l.seed(basis, map[uint64]leafGenerationLiveTotals{
		1: {LivePages: 2, LiveBytes: 2000},
		2: {LivePages: 1, LiveBytes: 500},
	})

	// Simulate commit 11 retiring 1 page of gen 1 (lastReachable=10).
	l.mu.Lock()
	l.totals[1] = leafGenerationLiveTotals{LivePages: 1, LiveBytes: 1000}
	l.stageRetirementLocked(10, 1, 1, 1000)
	l.basis.commitSeq = 11
	l.mu.Unlock()
	basis.commitSeq = 11

	// Simulate commit 12 retiring the final page of gen 1 (lastReachable=11).
	l.mu.Lock()
	delete(l.totals, 1)
	l.stageRetirementLocked(11, 1, 1, 1000)
	l.basis.commitSeq = 12
	l.mu.Unlock()
	basis.commitSeq = 12

	// Uncovered older durable slot before minTrackedHistoryCommitSeq (10) -> fail closed.
	if _, _, ok := l.lookupGCLiveAndRecoverable(nil, basis, view, 9, false, true); ok {
		t.Fatal("expected fail-closed ok=false when minRecoverable < minTrackedHistoryCommitSeq")
	}

	// Dry-run at minRecoverable=11: gen 1 is NOT live, IS recoverable, and staged entries are not drained.
	live, rec, ok := l.lookupGCLiveAndRecoverable(nil, basis, view, 11, false, true)
	if !ok {
		t.Fatal("expected ok=true at minRecoverable=11")
	}
	if _, isLive := live[1]; isLive {
		t.Fatal("gen 1 must not be in visible live set at commit 12")
	}
	if _, isRec := rec[1]; !isRec {
		t.Fatal("gen 1 must remain in recoverable set while slot at commit 11 exists")
	}
	if len(l.staged) != 2 {
		t.Fatalf("dry-run must not drain staged entries, got %d", len(l.staged))
	}

	// Non-dry-run at minRecoverable=11: drains lastReachable=10, retains lastReachable=11.
	live, rec, ok = l.lookupGCLiveAndRecoverable(nil, basis, view, 11, false, false)
	if !ok {
		t.Fatal("expected ok=true on non-dry-run at minRecoverable=11")
	}
	if _, isRec := rec[1]; !isRec {
		t.Fatal("gen 1 must remain in recoverable set at minRecoverable=11")
	}
	if len(l.staged) != 1 || l.staged[0].lastReachableCommitSeq != 11 {
		t.Fatalf("unexpected staged entries after drain(11): %+v", l.staged)
	}
	if _, isLive := live[2]; !isLive {
		t.Fatal("gen 2 must remain live")
	}

	// Non-dry-run at minRecoverable=12: drains lastReachable=11 -> gen 1 is GC-eligible!
	live, rec, ok = l.lookupGCLiveAndRecoverable(nil, basis, view, 12, false, false)
	if !ok {
		t.Fatal("expected ok=true on non-dry-run at minRecoverable=12")
	}
	if _, isLive := live[1]; isLive {
		t.Fatal("gen 1 must not be live")
	}
	if _, isRec := rec[1]; isRec {
		t.Fatal("gen 1 must be drained and GC-eligible once minRecoverable=12")
	}
	if len(l.staged) != 0 {
		t.Fatalf("expected 0 staged entries after drain(12), got %+v", l.staged)
	}
}

func assertPlanMatchesFreshScan(t *testing.T, db *DB, label string, wantScans int64) LeafGenerationPlan {
	t.Helper()
	var scans atomic.Int64
	restore := registerLeafGenerationLiveScanHook(func() {
		scans.Add(1)
	})
	plan, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{})
	restore()
	if err != nil {
		t.Fatalf("%s: LeafGenerationPlan: %v", label, err)
	}
	if got := scans.Load(); got != wantScans {
		t.Fatalf("%s: LeafGenerationPlan live scans=%d, want %d", label, got, wantScans)
	}

	// Ground truth full scan (bypassing both ledger and subtree cache).
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("%s: AcquireSnapshot returned nil", label)
	}
	defer func() { _ = snap.Close() }()
	fresh, err := db.scanLeafGenerationLiveStatsWithOptions(context.Background(), snap, leafGenerationLiveStatsScanOptions{
		DisableCache: true,
	})
	if err != nil {
		t.Fatalf("%s: fresh scan: %v", label, err)
	}
	planByGen := make(map[uint64]LeafGenerationPlanGeneration, len(plan.Generations))
	for _, g := range plan.Generations {
		planByGen[g.GenerationID] = g
		want := fresh.Generations[g.GenerationID]
		if g.LivePages != want.LivePages || g.BytesLive != want.LiveBytes {
			t.Fatalf("%s: gen %d mismatch: plan={pages:%d bytes:%d} fresh={pages:%d bytes:%d}",
				label, g.GenerationID, g.LivePages, g.BytesLive, want.LivePages, want.LiveBytes)
		}
	}
	for genID, want := range fresh.Generations {
		if want.LivePages == 0 && want.LiveBytes == 0 {
			continue
		}
		if _, ok := planByGen[genID]; !ok {
			t.Fatalf("%s: fresh scan found live gen %d ({pages:%d bytes:%d}) omitted from plan.Generations",
				label, genID, want.LivePages, want.LiveBytes)
		}
	}
	return plan
}

func snapshotDirLogSizes(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	for _, sub := range []string{LeafLogDirPath(dir), ValueLogDirPath(dir)} {
		entries, err := os.ReadDir(sub)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("ReadDir(%s): %v", sub, err)
		}
		for _, e := range entries {
			if e.IsDir() || filepath.Ext(e.Name()) != ".log" {
				continue
			}
			info, err := e.Info()
			if err != nil {
				t.Fatalf("Stat(%s): %v", e.Name(), err)
			}
			out[filepath.Join(sub, e.Name())] = info.Size()
		}
	}
	return out
}

func openLeafLedgerTestDB(t *testing.T, dir string) (*DB, *rewriteWriter) {
	t.Helper()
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
		t.Fatalf("Open(%s): %v", dir, err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	return db, leafLog
}

func TestLeafGenerationLedger_MatchesFullScanAcrossChurnDropReopenAndCrash(t *testing.T) {
	dir := t.TempDir()
	db, leafLog := openLeafLedgerTestDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			closeNoErr(t, leafLog)
			closeNoErr(t, db)
		}
	}()

	// Phase 1: Insert across multiple rotated generations, seed ledger on first Plan.
	writeLeafGenerationKeys(t, db, "alpha", 256, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2: %v", err)
	}
	writeLeafGenerationKeys(t, db, "beta", 256, 'b')

	assertPlanMatchesFreshScan(t, db, "seed", 1)
	// Second immediate Plan must resolve from ledger with 0 scans.
	assertPlanMatchesFreshScan(t, db, "warm-after-seed", 0)

	// Phase 2: Incremental churn (inserts, overwrites, deletes, rotation).
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen3: %v", err)
	}
	// Overwrite half of alpha (retires gen 1 leaves) + insert gamma.
	writeLeafGenerationKeyRange(t, db, "alpha", 0, 128, 'z')
	assertPlanMatchesFreshScan(t, db, "overwrite-half-alpha", 0)

	// Delete a slice of beta (triggers leaf shrinkage/merges).
	b := db.NewBatch()
	for i := 0; i < 128; i++ {
		if err := b.Delete([]byte(fmt.Sprintf("beta-%04d", i))); err != nil {
			closeNoErr(t, b)
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		closeNoErr(t, b)
		t.Fatal(err)
	}
	closeNoErr(t, b)
	assertPlanMatchesFreshScan(t, db, "delete-half-beta", 0)

	// Verify non-recursive persistence: persisting ledger adds 0 leaf_vlog / value_vlog bytes/files.
	logsBefore := snapshotDirLogSizes(t, dir)
	db.persistLeafGenerationLedger()
	logsAfter := snapshotDirLogSizes(t, dir)
	if !reflect.DeepEqual(logsBefore, logsAfter) {
		t.Fatalf("persistLeafGenerationLedger mutated log files:\nbefore=%v\nafter=%v", logsBefore, logsAfter)
	}

	// Phase 3: Clean reopen resolves Plan in 0 live scans with exact parity.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before reopen: %v", err)
	}
	closeNoErr(t, leafLog)
	closeNoErr(t, db)
	closed = true

	db, leafLog = openLeafLedgerTestDB(t, dir)
	closed = false
	ledgerPath := db.leafGenerationLedgerPath()
	info, err := os.Stat(ledgerPath)
	if err != nil {
		t.Fatalf("expected persisted ledger file %s: %v", ledgerPath, err)
	}
	if info.Size() >= leafGenerationLedgerMaxDiskBytes {
		t.Fatalf("persisted ledger size=%d >= %d", info.Size(), leafGenerationLedgerMaxDiskBytes)
	}
	assertPlanMatchesFreshScan(t, db, "clean-reopen", 0)

	// Phase 4: ProtectedRootIDs retention.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf protected: %v", err)
	}
	protectedRootID, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, "prot-key", []byte("prot-val")).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator protected: %v", err)
	}
	protectedPath, protectedFileID := currentLeafSegmentOrFatal(t, leafLog)
	protectedRawID := page.ValueLogSegmentID(protectedFileID)
	protRefs := collectLeafRefIDsFromRoot(t, db, protectedRootID)
	foundProtRef := false
	for ptr := range protRefs {
		if ptr.FileID == protectedRawID {
			foundProtRef = true
			break
		}
	}
	if !foundProtRef {
		t.Fatalf("protected root missing expected raw file id %d", protectedRawID)
	}

	// Advance live tree on a new generation so protected generation is not in user root.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf post-protected: %v", err)
	}
	writeLeafGenerationKeys(t, db, "alpha", 256, 'y')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint post-protected: %v", err)
	}
	if err := db.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback post-protected: %v", err)
	}
	// Detached PublishOrderedRootIterator does not alter committed roots, and
	// the subsequent batch applied its exact delta, so the ledger stays warm (0 scans).
	assertPlanMatchesFreshScan(t, db, "warm-after-detached-ordered-root", 0)

	if _, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		ProtectedRootIDs: []uint64{protectedRootID},
	}); err != nil {
		t.Fatalf("LeafGenerationGC with ProtectedRootIDs: %v", err)
	}
	if _, err := os.Stat(protectedPath); err != nil {
		t.Fatalf("ProtectedRootIDs segment %s was prematurely GC'd: %v", protectedPath, err)
	}

	// Phase 5: Unenumerated whole-root drop / system-root swap invalidates ledger fail-closed.
	if _, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(protectedRootID)).NewIterator(nil, nil)); err != nil {
		t.Fatalf("PublishOrderedRootIterator whole-root: %v", err)
	}
	// Drop / replace system root via raw PublishSystemRootIterator (simulating unenumerated whole-root drop).
	if _, err := db.PublishSystemRootIterator(mustFrozenRawMemtable(t, "drop-marker", []byte("1")).NewIterator(nil, nil)); err != nil {
		t.Fatalf("PublishSystemRootIterator: %v", err)
	}
	if ledger := db.existingLeafGenerationLedger(); ledger != nil {
		ledger.mu.RLock()
		stillValid := ledger.valid
		ledger.mu.RUnlock()
		if stillValid {
			t.Fatal("expected ledger to be invalidated (valid=false) on unenumerated system-root mutation")
		}
	}
	// Next Plan re-seeds via one scan and matches fresh scan exactly.
	assertPlanMatchesFreshScan(t, db, "reseed-after-system-root-drop", 1)
	assertPlanMatchesFreshScan(t, db, "warm-after-drop-reseed", 0)

	// Phase 6: Simulated unclean crash recovery (corrupt ledger file on disk).
	closeNoErr(t, leafLog)
	closeNoErr(t, db)
	closed = true

	rawLedger, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read persisted ledger for corruption test: %v", err)
	}
	if len(rawLedger) < 16 {
		t.Fatalf("persisted ledger too small: %d", len(rawLedger))
	}
	rawLedger[len(rawLedger)-1] ^= 0xAA // corrupt CRC trailer
	if err := os.WriteFile(ledgerPath, rawLedger, 0o600); err != nil {
		t.Fatalf("write corrupt ledger: %v", err)
	}

	db, leafLog = openLeafLedgerTestDB(t, dir)
	closed = false
	assertPlanMatchesFreshScan(t, db, "after-corrupt-ledger", 1)
	assertPlanMatchesFreshScan(t, db, "warm-after-corrupt-reseed", 0)

	// Phase 7: Simulated stale no_wal_fast crash (write new data, persist stale commitSeq ledger).
	staleLedger, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read ledger for stale test: %v", err)
	}
	writeLeafGenerationKeys(t, db, "crash-tail", 64, 'q')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint crash-tail: %v", err)
	}
	closeNoErr(t, leafLog)
	closeNoErr(t, db)
	closed = true

	// Overwrite with older valid-CRC ledger whose CommitSeq lags index.db.
	if err := os.WriteFile(ledgerPath, staleLedger, 0o600); err != nil {
		t.Fatalf("write stale ledger: %v", err)
	}
	db, leafLog = openLeafLedgerTestDB(t, dir)
	closed = false
	assertPlanMatchesFreshScan(t, db, "after-stale-crash-ledger", 1)
	assertPlanMatchesFreshScan(t, db, "warm-after-stale-reseed", 0)

	// Converge both durable root slots so minRecoverableCommitSeq >= minTrackedHistoryCommitSeq,
	// then verify GC resolves from the warm ledger with 0 live scans!
	if err := db.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback before warm GC: %v", err)
	}
	var gcScans atomic.Int64
	restore := registerLeafGenerationLiveScanHook(func() {
		gcScans.Add(1)
	})
	_, err = db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{DryRun: true})
	restore()
	if err != nil {
		t.Fatalf("LeafGenerationGC dry-run from warm ledger: %v", err)
	}
	if got := gcScans.Load(); got != 0 {
		t.Fatalf("expected 0 live scans on warm LeafGenerationGC, got %d", got)
	}
}

func TestLeafGenerationLedger_RejectsMismatchedHeaderOnLoad(t *testing.T) {
	dir := t.TempDir()
	db, leafLog := openLeafLedgerTestDB(t, dir)
	writeLeafGenerationKeys(t, db, "hdr", 64, 'h')
	assertPlanMatchesFreshScan(t, db, "seed", 1)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	closeNoErr(t, leafLog)
	closeNoErr(t, db)

	ledgerPath := filepath.Join(dir, leafGenerationLedgerFileName)
	data, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	// Verify manifestRevision field sits at payload offset [56:64].
	if len(data) < leafGenerationLedgerHeaderSize+leafGenerationLedgerTrailerSize {
		t.Fatalf("unexpected ledger length %d", len(data))
	}
	// Baseline clean reload must hit the warm ledger with 0 scans.
	db, leafLog = openLeafLedgerTestDB(t, dir)
	assertPlanMatchesFreshScan(t, db, "clean-reload", 0)
	closeNoErr(t, leafLog)
	closeNoErr(t, db)

	// Re-read persisted ledger, alter manifestRevision in the header, recompute
	// CRC so only the header/basis check rejects it, and verify fail-closed re-seed.
	tampered, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	payloadLen := len(tampered) - leafGenerationLedgerTrailerSize
	origRev := binary.LittleEndian.Uint64(tampered[56:64])
	binary.LittleEndian.PutUint64(tampered[56:64], origRev+1)
	binary.LittleEndian.PutUint32(tampered[payloadLen:], crc.Checksum(tampered[:payloadLen]))
	if err := os.WriteFile(ledgerPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	db, leafLog = openLeafLedgerTestDB(t, dir)
	assertPlanMatchesFreshScan(t, db, "mismatched-manifest-revision", 1)
	assertPlanMatchesFreshScan(t, db, "warm-after-mismatch-reseed", 0)
	closeNoErr(t, leafLog)
	closeNoErr(t, db)

	// Also verify mismatched commitSeq with valid CRC is rejected fail-closed.
	tamperedSeq, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatal(err)
	}
	seqPayloadLen := len(tamperedSeq) - leafGenerationLedgerTrailerSize
	origSeq := binary.LittleEndian.Uint64(tamperedSeq[16:24])
	binary.LittleEndian.PutUint64(tamperedSeq[16:24], origSeq+1)
	binary.LittleEndian.PutUint32(tamperedSeq[seqPayloadLen:], crc.Checksum(tamperedSeq[:seqPayloadLen]))
	if err := os.WriteFile(ledgerPath, tamperedSeq, 0o600); err != nil {
		t.Fatal(err)
	}
	db, leafLog = openLeafLedgerTestDB(t, dir)
	defer closeNoErr(t, leafLog)
	defer closeNoErr(t, db)
	assertPlanMatchesFreshScan(t, db, "mismatched-commit-seq", 1)
	assertPlanMatchesFreshScan(t, db, "warm-after-seq-mismatch-reseed", 0)
}

func TestLeafGenerationLedger_SeedDoesNotOverwriteNewerValidState(t *testing.T) {
	l := newLeafGenerationLedger()
	inc := testLeafGenIncarnation()
	newer := leafGenerationLedgerBasis{
		commitSeq:                  20,
		userRootPageID:             2,
		systemRootPageID:           3,
		leafGenerationStateVersion: 5,
		manifestRevision:           7,
		incarnation:                inc,
	}
	older := leafGenerationLedgerBasis{
		commitSeq:                  19,
		userRootPageID:             1,
		systemRootPageID:           3,
		leafGenerationStateVersion: 4,
		manifestRevision:           6,
		incarnation:                inc,
	}
	wantTotals := map[uint64]leafGenerationLiveTotals{2: {LivePages: 4, LiveBytes: 16384}}
	l.seed(newer, wantTotals)
	l.mu.Lock()
	l.stageRetirementLocked(19, 1, 1, 4096)
	l.mu.Unlock()

	// Older scan must not replace newer valid state or wipe staged history.
	l.seed(older, map[uint64]leafGenerationLiveTotals{1: {LivePages: 9, LiveBytes: 36864}})
	l.mu.RLock()
	if l.basis.commitSeq != newer.commitSeq || !reflect.DeepEqual(l.totals, wantTotals) || len(l.staged) != 1 {
		l.mu.RUnlock()
		t.Fatalf("older seed overwrote newer ledger: basis=%+v totals=%+v staged=%+v", l.basis, l.totals, l.staged)
	}
	l.mu.RUnlock()

	// Equal basis must also preserve staged retirement history.
	l.seed(newer, map[uint64]leafGenerationLiveTotals{2: {LivePages: 99, LiveBytes: 99}})
	l.mu.RLock()
	if !reflect.DeepEqual(l.totals, wantTotals) || len(l.staged) != 1 {
		l.mu.RUnlock()
		t.Fatalf("equal seed overwrote valid ledger: totals=%+v staged=%+v", l.totals, l.staged)
	}
	l.mu.RUnlock()
}

func TestLeafGenerationLedger_SharedFileIDFailsClosed(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := leafGenerationLedgerBasis{
		commitSeq:                  10,
		userRootPageID:             1,
		systemRootPageID:           2,
		leafGenerationStateVersion: 1,
		manifestRevision:           1,
		incarnation:                inc,
	}
	// Two sealed generations share raw fileID 77 (scalar FileToGeneration would
	// drop the secondary membership). lookupGCLiveAndRecoverable must fail closed.
	sharedManifest := &leafGenerationManifest{
		Version:             leafGenerationManifestVersion,
		CurrentGenerationID: 3,
		NextGenerationID:    4,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateSealed, FileIDs: []uint32{77}},
			{GenerationID: 2, State: leafGenerationStateSealed, FileIDs: []uint32{77}},
			{GenerationID: 3, State: leafGenerationStateWritable, FileIDs: []uint32{88}},
		},
	}
	sharedView := newLeafGenerationView(sharedManifest)
	l := newLeafGenerationLedger()
	l.seed(basis, map[uint64]leafGenerationLiveTotals{
		2: {LivePages: 1, LiveBytes: 4096},
	})
	if _, _, ok := l.lookupGCLiveAndRecoverable(nil, basis, sharedView, 10, true, true); ok {
		t.Fatal("expected lookupGCLiveAndRecoverable to fail closed when two sealed generations share a fileID")
	}

	// End-to-end DB GC must retain BOTH sealed generations sharing the live fileID.
	dir := t.TempDir()
	db, leafLog := openLeafLedgerTestDB(t, dir)
	defer closeNoErr(t, leafLog)
	defer closeNoErr(t, db)
	writeLeafGenerationKeys(t, db, "shared", 128, 's')
	sharedPath, sharedFileID := currentLeafSegmentOrFatal(t, leafLog)
	sharedRawID := page.ValueLogSegmentID(sharedFileID)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "other", 32, 'o')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback: %v", err)
	}
	db.mu.Lock()
	cloned := db.leafGenerationManifest.clone()
	// Add a duplicate sealed generation sharing sharedRawID.
	dupID := cloned.NextGenerationID
	cloned.NextGenerationID++
	cloned.Generations = append(cloned.Generations, leafGenerationRecord{
		GenerationID: dupID,
		State:        leafGenerationStateSealed,
		FileIDs:      []uint32{sharedRawID},
	})
	db.setLeafGenerationManifestLocked(cloned)
	db.mu.Unlock()
	if err := db.publishLeafGenerationState(false); err != nil {
		t.Fatalf("publishLeafGenerationState: %v", err)
	}
	// Seed ledger so GC would take the warm path unless shared-fileID guard triggers.
	assertPlanMatchesFreshScan(t, db, "shared-file-plan", 1)
	stats, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC with shared fileID: %v", err)
	}
	if stats.GenerationsEligible != 0 {
		t.Fatalf("expected 0 eligible generations when sealed generations share live fileID %d, got %+v", sharedRawID, stats)
	}
	if _, err := os.Stat(sharedPath); err != nil {
		t.Fatalf("shared file %s missing: %v", sharedPath, err)
	}
}

func TestLeafGenerationGC_WarmLedgerProtectedRootsHonorsScanBudget(t *testing.T) {
	dir := t.TempDir()
	db, leafLog := openLeafLedgerTestDB(t, dir)
	defer closeNoErr(t, leafLog)
	defer closeNoErr(t, db)

	writeLeafGenerationKeys(t, db, "base", 64, 'b')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf protected: %v", err)
	}
	// Create two distinct detached protected roots (plus a multi-page tree) so
	// scanning them requires >1 internal page read against scanPageBudget=1.
	kvs1 := make([]any, 0, 512*2)
	kvs2 := make([]any, 0, 512*2)
	for i := 0; i < 512; i++ {
		kvs1 = append(kvs1, fmt.Sprintf("prot1-%04d", i), fmt.Sprintf("val-%04d-%0128d", i, i))
		kvs2 = append(kvs2, fmt.Sprintf("prot2-%04d", i), fmt.Sprintf("val-%04d-%0128d", i, i))
	}
	protRoot1, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, kvs1...).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator 1: %v", err)
	}
	protRoot2, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, kvs2...).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator 2: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := db.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback: %v", err)
	}
	// Warm the ledger for the committed root.
	assertPlanMatchesFreshScan(t, db, "warm-before-budgeted-protected-gc", 1)

	// Budget of 1 page must interrupt the protected-root scan even though the
	// committed tree resolves from the warm ledger.
	_, err = db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DryRun:           true,
		ProtectedRootIDs: []uint64{protRoot1, protRoot2},
		scanPageBudget:   1,
	})
	if !errors.Is(err, ErrLeafGenerationScanIncomplete) {
		t.Fatalf("expected ErrLeafGenerationScanIncomplete for budgeted protected-root scan on warm ledger, got %v", err)
	}
}

func TestLeafGenerationLedger_ClearsGroupedCacheOnInvalidateAndSeed(t *testing.T) {
	l := newLeafGenerationLedger()
	key := groupedRecordKey{fileID: 123, start: 4096}
	info := leafGenerationGroupedFrameInfo{recordLen: 8192, expectedLen: 8188, k: 2, rawLen: 4096, offsets: []uint32{0, 2048, 4096}}

	l.grouped.store(key, info)
	if got := l.grouped.len(); got != 1 {
		t.Fatalf("grouped cache len before invalidate=%d, want 1", got)
	}
	l.invalidate()
	if got := l.grouped.len(); got != 0 {
		t.Fatalf("grouped cache len after invalidate=%d, want 0", got)
	}

	l.grouped.store(key, info)
	if got := l.grouped.len(); got != 1 {
		t.Fatalf("grouped cache len before seed=%d, want 1", got)
	}
	basis := leafGenerationLedgerBasis{
		commitSeq:   10,
		incarnation: testLeafGenIncarnation(),
	}
	l.seed(basis, map[uint64]leafGenerationLiveTotals{1: {LivePages: 1, LiveBytes: 4096}})
	if got := l.grouped.len(); got != 0 {
		t.Fatalf("grouped cache len after seed=%d, want 0", got)
	}

	// Verify monotonic version advances on drainStagedBeforeLocked so a
	// concurrent drain during persist cannot have l.dirty cleared.
	l.mu.Lock()
	l.dirty = false
	vBefore := l.version
	l.stageRetirementLocked(9, 1, 1, 4096)
	l.drainStagedBeforeLocked(10)
	vAfter := l.version
	dirtyAfter := l.dirty
	l.mu.Unlock()
	if vAfter <= vBefore || !dirtyAfter {
		t.Fatalf("expected drainStagedBeforeLocked to bump version (%d->%d) and set dirty=%t", vBefore, vAfter, dirtyAfter)
	}
}

func BenchmarkLeafGenerationPlan_100KOuterLeaves_LedgerVsScan(b *testing.B) {
	// Target outer leaves can be overridden for fast smoke runs via env.
	targetLeaves := 100_000
	if raw := os.Getenv("TREEDB_L6A_BENCH_LEAVES"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			targetLeaves = n
		}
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
			Compression: ValueLogCompressionOff,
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

	// Use 480 B pseudo-random (incompressible, below inline threshold) values so
	// ~8 keys fill each 4 KiB outer leaf. Insert in chunks of 4,096 keys across
	// multiple rotated generations.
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
		raw := db.NewBatch()
		for k := i; k < end; k++ {
			var key [16]byte
			copy(key[:], "l6a-")
			binary.BigEndian.PutUint64(key[4:12], uint64(k))
			// Simple xorshift-like pattern so prefix compression doesn't collapse values.
			x := uint64(k)*0x9e3779b97f4a7c15 + 0xbf58476d1ce4e5b9
			for j := 0; j < len(valBuf); j += 8 {
				x ^= x << 13
				x ^= x >> 7
				x ^= x << 17
				n := len(valBuf) - j
				if n >= 8 {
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

	// Warm & seed the ledger once.
	seedStart := time.Now()
	seedPlan, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{})
	if err != nil {
		b.Fatalf("seed LeafGenerationPlan: %v", err)
	}
	seedDur := time.Since(seedStart)
	var totalLivePages int
	for _, g := range seedPlan.Generations {
		totalLivePages += g.LivePages
	}
	b.Logf("built %d gens, %d live outer leaves (seed scan %s)", len(seedPlan.Generations), totalLivePages, seedDur)

	// Guard against accidentally losing ledger parity.
	if totalLivePages == 0 {
		b.Fatal("expected non-zero live outer leaves")
	}

	b.Run("Ledger", func(b *testing.B) {
		var scans, pages atomic.Uint64
		restoreScan := registerLeafGenerationLiveScanHook(func() { scans.Add(1) })
		restorePages := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
			pages.Add(res.counters.PagesVisited)
		})
		defer restoreScan()
		defer restorePages()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			plan, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{})
			if err != nil {
				b.Fatalf("LeafGenerationPlan(Ledger): %v", err)
			}
			if len(plan.Generations) != len(seedPlan.Generations) {
				b.Fatalf("gen count=%d want %d", len(plan.Generations), len(seedPlan.Generations))
			}
		}
		b.StopTimer()
		if b.N > 0 {
			b.ReportMetric(float64(scans.Load())/float64(b.N), "scans/op")
			b.ReportMetric(float64(pages.Load())/float64(b.N), "pages/op")
		}
	})

	b.Run("FullScan", func(b *testing.B) {
		var scans, pages atomic.Uint64
		restoreScan := registerLeafGenerationLiveScanHook(func() { scans.Add(1) })
		restorePages := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
			pages.Add(res.counters.PagesVisited)
		})
		defer restoreScan()
		defer restorePages()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			if l := db.existingLeafGenerationLedger(); l != nil {
				l.invalidate()
			}
			db.clearLeafGenerationReachabilityCaches()
			db.leafGenerationResumeSession().detach()
			b.StartTimer()

			if _, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{}); err != nil {
				b.Fatalf("LeafGenerationPlan(FullScan): %v", err)
			}
		}
		b.StopTimer()
		if b.N > 0 {
			b.ReportMetric(float64(scans.Load())/float64(b.N), "scans/op")
			b.ReportMetric(float64(pages.Load())/float64(b.N), "pages/op")
		}
	})
}

func makeOrderedRootTestDelta(t *testing.T, sets map[string]string, dels []string) *batchpkg.Batch {
	t.Helper()
	mt := memtable.NewAppendOnlyWithEntryCapacity(len(sets) + len(dels))
	for k, v := range sets {
		mt.Set([]byte(k), []byte(v))
	}
	for _, k := range dels {
		mt.Delete([]byte(k))
	}
	mt.Freeze()
	it := mt.NewIterator(nil, nil)
	delta, err := OrderedRootDeltaBatchFromIterator(it)
	_ = it.Close()
	if err != nil {
		t.Fatalf("OrderedRootDeltaBatchFromIterator: %v", err)
	}
	return delta
}

func TestLeafGenerationLedger_OrderedRootCollectionCommitsStayValidAndZeroScanAudit(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)
	ctx := context.Background()

	// Create an initial collection root and publish its descriptor in SystemRootPageID.
	initDelta := makeOrderedRootTestDelta(t, map[string]string{
		"span-0001": "payload-0001",
		"span-0002": "payload-0002",
		"span-0003": "payload-0003",
	}, nil)
	defer func() { _ = initDelta.Close() }()

	descKey := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "traces"...)
	_, roots, err := db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
		[]OrderedRootDeltaBatchPublishInput{{BaseRoot: 0, Delta: initDelta}},
		func(newRoots []uint64) (iterator.UnsafeIterator, error) {
			sys := memtable.NewAppendOnlyWithEntryCapacity(1)
			sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
			sys.Freeze()
			return sys.NewIterator(nil, nil), nil
		},
	)
	if err != nil {
		t.Fatalf("initial PublishOrderedRootDeltaBatchGroup: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush initial: %v", err)
	}
	colRoot := roots[0]

	// Seed both valueLogSegmentLedger and leafGenerationLedger via one audit.
	if _, err := db.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
		t.Fatalf("seed CompactStoragePlan: %v", err)
	}
	ll := db.existingLeafGenerationLedger()
	if ll == nil {
		t.Fatal("expected leafGenerationLedger")
	}

	// Publish multiple collection commits (puts + deletes) that mutate both
	// colRoot and SystemRootPageID — the exact traces-db WriteSpans/Prune pattern.
	for round := 0; round < 4; round++ {
		sets := map[string]string{
			fmt.Sprintf("span-r%d-a", round): fmt.Sprintf("val-a-%d", round),
			fmt.Sprintf("span-r%d-b", round): fmt.Sprintf("val-b-%d", round),
		}
		var dels []string
		if round > 0 {
			dels = []string{fmt.Sprintf("span-r%d-a", round-1)}
		}
		d := makeOrderedRootTestDelta(t, sets, dels)
		_, nextRoots, err := db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
			[]OrderedRootDeltaBatchPublishInput{{BaseRoot: colRoot, Delta: d}},
			func(newRoots []uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(1)
				sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		)
		_ = d.Close()
		if err != nil {
			t.Fatalf("round %d PublishOrderedRootDeltaBatchGroup: %v", round, err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush round %d: %v", round, err)
		}
		colRoot = nextRoots[0]
	}

	// CompactStoragePlan must hit BOTH ledgers with 0 reachability scans!
	var scans atomic.Int64
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scans.Add(1)
	})
	defer restore()

	warmStats, err := db.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("warm CompactStoragePlan: %v", err)
	}
	if got := scans.Load(); got != 0 {
		ll.mu.RLock()
		valid, basis := ll.valid, ll.basis
		ll.mu.RUnlock()
		st := db.state.Load()
		t.Fatalf("expected 0 reachability scans after ordered-root collection commits, got %d (leafLedger valid=%v basis=%+v; state commit=%d sysRoot=%d leafVer=%d)",
			got, valid, basis, st.CommitSeq, st.SystemRootPageID, st.LeafGenerationStateVersion)
	}

	// Verify warm ledger totals match a cold full scan exactly.
	ll.invalidate()
	db.clearLeafGenerationReachabilityCaches()
	scans.Store(0)
	coldStats, err := db.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true})
	if err != nil {
		t.Fatalf("cold CompactStoragePlan: %v", err)
	}
	if scans.Load() == 0 {
		t.Fatal("expected cold CompactStoragePlan to run a reachability scan")
	}
	if !reflect.DeepEqual(warmStats.LeafGenerationPlan.Generations, coldStats.LeafGenerationPlan.Generations) {
		t.Fatalf("warm vs cold LeafGenerationPlan mismatch:\nwarm=%+v\ncold=%+v",
			warmStats.LeafGenerationPlan.Generations, coldStats.LeafGenerationPlan.Generations)
	}
}

func TestLeafGenerationLedger_SeedAndCatchUpAcrossConcurrentCollectionCommits(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)
	ctx := context.Background()

	// Establish initial collection root.
	initDelta := makeOrderedRootTestDelta(t, map[string]string{
		"c-0001": "v-0001",
		"c-0002": "v-0002",
	}, nil)
	defer func() { _ = initDelta.Close() }()
	descKey := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "traces"...)
	_, roots, err := db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
		[]OrderedRootDeltaBatchPublishInput{{BaseRoot: 0, Delta: initDelta}},
		func(newRoots []uint64) (iterator.UnsafeIterator, error) {
			sys := memtable.NewAppendOnlyWithEntryCapacity(1)
			sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
			sys.Freeze()
			return sys.NewIterator(nil, nil), nil
		},
	)
	if err != nil {
		t.Fatalf("initial PublishOrderedRootDeltaBatchGroup: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush initial: %v", err)
	}
	colRoot := roots[0]

	ll := db.leafGenerationLedger()
	if ll == nil {
		t.Fatal("expected leafGenerationLedger")
	}
	ll.invalidate()

	// Start seed scan tracker BEFORE acquiring snapshot (simulating a long
	// cold audit scan while foreground collection & user commits keep landing).
	seedHandle := ll.beginSeedScanTracker()
	defer seedHandle.release()

	db.mu.RLock()
	manifest := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	if len(snap.leafGenerationIDs) > 0 {
		snap.releaseLeafGenerationPins()
	}
	seedBasis, ok := captureLeafGenerationLedgerBasis(snap, manifest)
	if !ok {
		t.Fatal("captureLeafGenerationLedgerBasis failed")
	}
	scanStats, err := db.leafGenerationLiveStatsForSnapshotWithOptions(ctx, snap, nil, nil, 0)
	if err != nil {
		t.Fatalf("leafGenerationLiveStatsForSnapshotWithOptions: %v", err)
	}

	// Land 5 concurrent commits (mix of collection/system-root + user-root) while
	// the scan at seedBasis.commitSeq was in flight.
	for i := 0; i < 3; i++ {
		d := makeOrderedRootTestDelta(t, map[string]string{
			fmt.Sprintf("c-live-%d", i): fmt.Sprintf("payload-%d", i),
		}, nil)
		_, nextRoots, err := db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
			[]OrderedRootDeltaBatchPublishInput{{BaseRoot: colRoot, Delta: d}},
			func(newRoots []uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(1)
				sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		)
		_ = d.Close()
		if err != nil {
			t.Fatalf("concurrent collection commit %d: %v", i, err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush %d: %v", i, err)
		}
		colRoot = nextRoots[0]
	}
	for i := 0; i < 2; i++ {
		b := db.NewBatch().(*Batch)
		if err := b.Set([]byte(fmt.Sprintf("u-live-%d", i)), []byte(fmt.Sprintf("uval-%d", i))); err != nil {
			t.Fatalf("user Set %d: %v", i, err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("user WriteSync %d: %v", i, err)
		}
		closeNoErr(t, b)
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush user %d: %v", i, err)
		}
	}

	// Seed + catch up from seedBasis across all 5 concurrent commits!
	if !db.seedLeafGenerationLedgerAndCatchUp(ctx, snap, seedBasis, scanStats.Generations) {
		t.Fatal("expected seedLeafGenerationLedgerAndCatchUp to converge across concurrent collection+user commits")
	}
	seedHandle.release()

	liveState := db.state.Load()
	ll.mu.RLock()
	gotValid, gotSeq := ll.valid, ll.basis.commitSeq
	ll.mu.RUnlock()
	if !gotValid || gotSeq != liveState.CommitSeq {
		t.Fatalf("expected caught-up leaf ledger valid=true commitSeq=%d, got valid=%v commitSeq=%d",
			liveState.CommitSeq, gotValid, gotSeq)
	}

	// Next LeafGenerationPlan must hit the caught-up ledger with 0 scans and
	// match a cold scan byte-for-byte!
	var leafScans atomic.Int64
	restoreLeafScan := registerLeafGenerationLiveScanHook(func() { leafScans.Add(1) })
	defer restoreLeafScan()

	warmPlan, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{})
	if err != nil {
		t.Fatalf("warm LeafGenerationPlan: %v", err)
	}
	if got := leafScans.Load(); got != 0 {
		t.Fatalf("expected 0 leaf scans after seedAndCatchUp, got %d", got)
	}

	ll.invalidate()
	db.clearLeafGenerationReachabilityCaches()
	leafScans.Store(0)
	coldPlan, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{})
	if err != nil {
		t.Fatalf("cold LeafGenerationPlan: %v", err)
	}
	if leafScans.Load() == 0 {
		t.Fatal("expected cold LeafGenerationPlan to scan")
	}
	if !reflect.DeepEqual(warmPlan.Generations, coldPlan.Generations) {
		t.Fatalf("warm vs cold LeafGenerationPlan after catchup mismatch:\nwarm=%+v\ncold=%+v",
			warmPlan.Generations, coldPlan.Generations)
	}
}

func TestLeafGenerationLedger_ApplyStepRejectsNewerIndexID(t *testing.T) {
	inc := testLeafGenIncarnation()
	basis := leafGenerationLedgerBasis{
		commitSeq:                  10,
		userRootPageID:             1,
		systemRootPageID:           2,
		leafGenerationStateVersion: 1,
		manifestRevision:           1,
		incarnation:                inc,
	}
	l := newLeafGenerationLedger()
	l.seed(basis, map[uint64]leafGenerationLiveTotals{1: {LivePages: 2, LiveBytes: 8192}})

	// Step from an older indexID must be ignored without invalidating.
	l.mu.Lock()
	l.applyResolvedStepLocked(leafGenerationResolvedStep{
		step: leafGenerationLedgerStep{
			indexID:   inc.indexID - 1,
			commitSeq: 11,
		},
	})
	validAfterOlder := l.valid
	// Step from a newer indexID must invalidate fail-closed.
	l.applyResolvedStepLocked(leafGenerationResolvedStep{
		step: leafGenerationLedgerStep{
			indexID:   inc.indexID + 1,
			commitSeq: 11,
		},
	})
	validAfterNewer := l.valid
	l.mu.Unlock()
	if !validAfterOlder {
		t.Fatal("older indexID step unexpectedly invalidated ledger")
	}
	if validAfterNewer {
		t.Fatal("newer indexID step failed to invalidate ledger")
	}
}

func TestLeafGenerationLedger_SeedAndCatchUpFailsClosedOnGapAndSupersededIndex(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)
	ctx := context.Background()

	writeLeafGenerationKeys(t, db, "gap-init", 32, 'g')
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush init: %v", err)
	}
	ll := db.leafGenerationLedger()
	if ll == nil {
		t.Fatal("expected leafGenerationLedger")
	}
	ll.invalidate()

	seedHandle := ll.beginSeedScanTracker()
	defer seedHandle.release()

	db.mu.RLock()
	manifest := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	if len(snap.leafGenerationIDs) > 0 {
		snap.releaseLeafGenerationPins()
	}
	seedBasis, ok := captureLeafGenerationLedgerBasis(snap, manifest)
	if !ok {
		t.Fatal("captureLeafGenerationLedgerBasis failed")
	}
	scanStats, err := db.leafGenerationLiveStatsForSnapshotWithOptions(ctx, snap, nil, nil, 0)
	if err != nil {
		t.Fatalf("leafGenerationLiveStatsForSnapshotWithOptions: %v", err)
	}

	// Commit while scan is in flight, then drop catch-up history to simulate
	// queue eviction/gap.
	writeLeafGenerationKeys(t, db, "gap-live", 16, 'h')
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush live: %v", err)
	}
	ll.mu.Lock()
	ll.clearCatchupLocked()
	ll.mu.Unlock()

	if db.seedLeafGenerationLedgerAndCatchUp(ctx, snap, seedBasis, scanStats.Generations) {
		t.Fatal("expected seedLeafGenerationLedgerAndCatchUp to fail closed on catch-up gap")
	}
	ll.mu.RLock()
	if ll.valid {
		ll.mu.RUnlock()
		t.Fatal("ledger must remain invalid after failed catch-up")
	}
	ll.mu.RUnlock()

	// Also verify superseded index cutover (VacuumIndexOnline) fails closed and
	// never installs the pre-vacuum snapshot basis.
	seedHandle.release()
	snap2 := db.AcquireSnapshot()
	if snap2 == nil {
		t.Fatal("AcquireSnapshot 2 returned nil")
	}
	defer func() { _ = snap2.Close() }()
	if len(snap2.leafGenerationIDs) > 0 {
		snap2.releaseLeafGenerationPins()
	}
	db.mu.RLock()
	manifest2 := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	seedBasis2, ok := captureLeafGenerationLedgerBasis(snap2, manifest2)
	if !ok {
		t.Fatal("captureLeafGenerationLedgerBasis 2 failed")
	}
	scanStats2, err := db.leafGenerationLiveStatsForSnapshotWithOptions(ctx, snap2, nil, nil, 0)
	if err != nil {
		t.Fatalf("leafGenerationLiveStatsForSnapshotWithOptions 2: %v", err)
	}
	// Keep snap2 open across VacuumIndexOnline (mirroring a live scan snapshot
	// racing with online vacuum cutover) so snap2.idx remains non-nil and
	// differs from db.idx.Load().
	if err := db.VacuumIndexOnline(ctx); errors.Is(err, ErrVacuumUnsupported) {
		t.Logf("skipping VacuumIndexOnline superseded-index subcheck: %v", err)
		return
	} else if err != nil {
		t.Fatalf("VacuumIndexOnline: %v", err)
	}
	ll.invalidate()
	if db.seedLeafGenerationLedgerAndCatchUp(ctx, snap2, seedBasis2, scanStats2.Generations) {
		t.Fatal("expected seedLeafGenerationLedgerAndCatchUp to fail closed after VacuumIndexOnline superseded snap.idx")
	}
	ll.mu.RLock()
	if ll.valid {
		ll.mu.RUnlock()
		t.Fatal("ledger must remain invalid after superseded-index seed attempt")
	}
	ll.mu.RUnlock()
}

func TestLeafGenerationLedger_AppendCatchupCompactsInPlaceAndClearsOnRelease(t *testing.T) {
	l := newLeafGenerationLedger()
	handle := l.beginSeedScanTracker()
	l.mu.Lock()
	for i := 0; i < leafGenerationLedgerMaxPendingSteps*3; i++ {
		l.appendCatchupLocked(leafGenerationLedgerStep{
			commitSeq: uint64(i + 1),
		})
	}
	gotLen := len(l.catchup)
	gotCap := cap(l.catchup)
	firstSeq := l.catchup[0].commitSeq
	lastSeq := l.catchup[len(l.catchup)-1].commitSeq
	l.mu.Unlock()

	if gotLen != leafGenerationLedgerMaxPendingSteps {
		t.Fatalf("catchup len=%d want %d", gotLen, leafGenerationLedgerMaxPendingSteps)
	}
	if gotCap > leafGenerationLedgerMaxPendingSteps*2 {
		t.Fatalf("catchup cap=%d grew unbounded (want <= %d)", gotCap, leafGenerationLedgerMaxPendingSteps*2)
	}
	wantLast := uint64(leafGenerationLedgerMaxPendingSteps * 3)
	wantFirst := wantLast - uint64(leafGenerationLedgerMaxPendingSteps) + 1
	if firstSeq != wantFirst || lastSeq != wantLast {
		t.Fatalf("catchup window=[%d..%d] want [%d..%d]", firstSeq, lastSeq, wantFirst, wantLast)
	}

	handle.release()
	l.mu.Lock()
	afterRelease := l.catchup
	l.mu.Unlock()
	if afterRelease != nil {
		t.Fatalf("expected catchup slice to be nil after release(), got len=%d cap=%d", len(afterRelease), cap(afterRelease))
	}
}

func TestLeafGenerationLedger_PiggybackedStageSystemOpsCollectionDescriptorFailsClosed(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)
	ctx := context.Background()

	// Build a detached collection root whose outer leaves are NOT part of the
	// upcoming PublishOrderedRootDeltaBatchGroup inputs.
	detachedDelta := makeOrderedRootTestDelta(t, map[string]string{
		"sneaky-1": "payload-1",
		"sneaky-2": "payload-2",
	}, nil)
	defer func() { _ = detachedDelta.Close() }()
	detachedRoot, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, "sneaky-k", []byte("sneaky-v")).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator detached: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush detached: %v", err)
	}

	// Establish a normal tracked collection root and seed the ledger.
	initDelta := makeOrderedRootTestDelta(t, map[string]string{"k1": "v1"}, nil)
	defer func() { _ = initDelta.Close() }()
	descMain := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "main"...)
	_, roots, err := db.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
		[]OrderedRootDeltaBatchPublishInput{{BaseRoot: 0, Delta: initDelta}},
		func(newRoots []uint64) (iterator.UnsafeIterator, error) {
			sys := memtable.NewAppendOnlyWithEntryCapacity(1)
			sys.Set(descMain, encodeCollectionRootDescriptorRootID(newRoots[0]))
			sys.Freeze()
			return sys.NewIterator(nil, nil), nil
		},
	)
	if err != nil {
		t.Fatalf("initial PublishOrderedRootDeltaBatchGroup: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush init: %v", err)
	}
	mainRoot := roots[0]

	if _, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{}); err != nil {
		t.Fatalf("seed LeafGenerationPlan: %v", err)
	}
	ll := db.existingLeafGenerationLedger()
	if ll == nil {
		t.Fatal("expected leafGenerationLedger")
	}

	// Stage a piggybacked system KV op that attaches detachedRoot under a
	// collection descriptor outside BuildNativeSystemDelta, then commit via
	// RootPublicationBuildGroup (without nativeResources so finalizeLocked
	// drains piggybacked StageSystemOps).
	descSneaky := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "sneaky"...)
	var stagedCommitted atomic.Bool
	if err := db.StageSystemOps([]SystemKVOp{{
		Key:   descSneaky,
		Value: encodeCollectionRootDescriptorRootID(detachedRoot),
	}}, func() { stagedCommitted.Store(true) }); err != nil {
		t.Fatalf("StageSystemOps: %v", err)
	}

	group, err := db.BeginRootPublicationBuildGroup()
	if err != nil {
		t.Fatalf("BeginRootPublicationBuildGroup: %v", err)
	}
	defer func() { _ = group.Close() }()
	sysDelta := batchpkg.New(nil, 256)
	_ = sysDelta.Set([]byte("catalog/main/meta"), []byte("v2"))
	if err := group.BuildNativeSystemDelta(sysDelta); err != nil {
		_ = sysDelta.Close()
		t.Fatalf("BuildNativeSystemDelta: %v", err)
	}
	_ = sysDelta.Close()
	_ = mainRoot
	finalizeNativeBuildGroupEmptyCarrier(t, db, group)
	if !stagedCommitted.Load() {
		t.Fatal("expected finalizeLocked to piggyback and commit queued StageSystemOps")
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush post-piggyback: %v", err)
	}

	ll.drainPending(db)
	ll.mu.RLock()
	stillValid := ll.valid
	ll.mu.RUnlock()
	if stillValid {
		t.Fatal("expected leafGenerationLedger to fail closed when piggybacked StageSystemOps mutates collection/root/*")
	}

	// Re-seeding via LeafGenerationPlan must match a fresh full scan including detachedRoot!
	assertPlanMatchesFreshScan(t, db, "reseed-after-piggybacked-collection-descriptor", 1)
}

func TestLeafGenerationLedger_SeedAndCatchUpDrainsPendingPreservingStagedHistory(t *testing.T) {
	db, leafLog, _ := openLeafGenerationPackTestDB(t)
	ctx := context.Background()

	writeLeafGenerationKeys(t, db, "stg-init", 32, 'a')
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush init: %v", err)
	}
	if _, err := db.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{}); err != nil {
		t.Fatalf("seed LeafGenerationPlan: %v", err)
	}
	ll := db.existingLeafGenerationLedger()
	if ll == nil {
		t.Fatal("expected leafGenerationLedger")
	}
	ll.mu.Lock()
	seedSeq := ll.basis.commitSeq
	ll.stageRetirementLocked(seedSeq, 1, 1, 4096)
	ll.mu.Unlock()

	// Commit a second user write so live commitSeq > seedSeq, then simulate an
	// undrained no-op/manifest step still sitting in ll.pending by holding
	// ll.basis.leafGenerationStateVersion one step behind live state with a
	// matching manifestOnly step queued in ll.pending.
	writeLeafGenerationKeys(t, db, "stg-next", 16, 'b')
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush next: %v", err)
	}
	if err := db.publishLeafGenerationState(false); err != nil {
		t.Fatalf("publishLeafGenerationState: %v", err)
	}
	curState := db.state.Load()
	ll.mu.Lock()
	// Rewind leafGenerationStateVersion by 1 and place the manifest step into
	// ll.pending so l.isNewerBasisLocked(liveBasis) would return false unless
	// seedLeafGenerationLedgerAndCatchUp drains ll.pending first!
	ll.basis.leafGenerationStateVersion = curState.LeafGenerationStateVersion - 1
	ll.pending = []leafGenerationLedgerStep{{
		manifestOnly:           true,
		indexID:                ll.basis.incarnation.indexID,
		commitSeq:              curState.CommitSeq,
		oldUserRootID:          curState.RootPageID,
		oldSysRootID:           curState.SystemRootPageID,
		newUserRootID:          curState.RootPageID,
		newSysRootID:           curState.SystemRootPageID,
		oldLeafGenStateVersion: curState.LeafGenerationStateVersion - 1,
		newLeafGenStateVersion: curState.LeafGenerationStateVersion,
		newManifestRevision:    ll.basis.manifestRevision,
		oldView:                curState.LeafGenerations,
		newView:                curState.LeafGenerations,
	}}
	ll.mu.Unlock()

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	db.mu.RLock()
	manifest := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	basis, ok := captureLeafGenerationLedgerBasis(snap, manifest)
	if !ok {
		t.Fatal("captureLeafGenerationLedgerBasis failed")
	}
	if db.seedLeafGenerationLedgerAndCatchUp(ctx, snap, basis, map[uint64]leafGenerationLiveTotals{1: {LivePages: 1, LiveBytes: 4096}}) {
		t.Fatal("expected seedLeafGenerationLedgerAndCatchUp to return false when existing valid ledger already covers live basis")
	}
	ll.mu.RLock()
	gotMinTracked := ll.minTrackedHistoryCommitSeq
	gotStaged := len(ll.staged)
	ll.mu.RUnlock()
	if gotMinTracked != seedSeq || gotStaged == 0 {
		t.Fatalf("expected older minTracked=%d and staged>0 preserved, got minTracked=%d staged=%d", seedSeq, gotMinTracked, gotStaged)
	}
}
