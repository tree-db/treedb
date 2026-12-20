package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func readAllLiveKVForParity(t *testing.T, db *DB) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte)
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	defer closeNoErr(t, it)
	for ; it.Valid(); it.Next() {
		k := append([]byte(nil), it.Key()...)
		v := append([]byte(nil), it.Value()...)
		out[string(k)] = v
	}
	if err := it.Error(); err != nil {
		t.Fatalf("Iterator error: %v", err)
	}
	return out
}

func assertKVParity(t *testing.T, got, want map[string][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("key count mismatch: got=%d want=%d", len(got), len(want))
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok {
			t.Fatalf("missing key %q", k)
		}
		if !bytes.Equal(gv, wv) {
			t.Fatalf("value mismatch for key %q: got len=%d want len=%d", k, len(gv), len(wv))
		}
	}
}

func TestCompactStoragePrecomputedRewrite_MatchingStateTokenSkipsRedundantScanAndMatchesParity(t *testing.T) {
	// Control: baseline fresh-scan rewrite (no precomputed audit, cold live-bytes cache).
	controlDB := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
	controlDir := controlDB.dir
	controlWant := readAllLiveKVForParity(t, controlDB)
	clearRewritePlanLiveBytesCacheForTest(controlDB)
	var controlLiveScans atomic.Uint64
	unregControlLive := registerRewritePlanLiveEstimateHook(func() { controlLiveScans.Add(1) })
	controlOpts := compactStorageRewritePlanOptions(CompactStorageOptions{Mode: CompactStorageFull}, []string{""})
	controlOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
	controlOpts.compressionTier = compresspolicy.TierColdCompact
	controlRewrite, err := controlDB.valueLogRewriteOnlineWithOwner(context.Background(), controlOpts, true, nil)
	unregControlLive()
	if err != nil {
		closeNoErr(t, controlDB)
		t.Fatalf("control valueLogRewriteOnlineWithOwner: %v", err)
	}
	if controlLiveScans.Load() != 1 {
		closeNoErr(t, controlDB)
		t.Fatalf("control live-estimate scans=%d want 1", controlLiveScans.Load())
	}
	if controlRewrite.SourceSegmentsRequested == 0 || controlRewrite.RecordsCopied == 0 {
		closeNoErr(t, controlDB)
		t.Fatalf("control rewrite did not copy expected records: %+v", controlRewrite)
	}
	closeNoErr(t, controlDB)

	reopenedControl, err := Open(Options{Dir: controlDir})
	if err != nil {
		t.Fatalf("reopen control: %v", err)
	}
	controlGot := readAllLiveKVForParity(t, reopenedControl)
	closeNoErr(t, reopenedControl)
	assertKVParity(t, controlGot, controlWant)

	// Subject: CompactStorageFull with rewritePlanLiveBytesCache cleared right
	// after the initial audit during checkpoint(true) while StateToken stays unchanged.
	db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
	dir := db.dir
	wantKV := readAllLiveKVForParity(t, db)
	var (
		liveScans              atomic.Uint64
		reachabilityScans      atomic.Uint64
		scansBeforeRewriteRoot atomic.Uint64
		enteredRewriteRoot     atomic.Bool
		clearedCache           atomic.Bool
	)
	unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
	unregReach := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		reachabilityScans.Add(1)
	})
	unregRoot := registerValueLogRewriteScanRootHook(func(uint64) {
		if enteredRewriteRoot.CompareAndSwap(false, true) {
			scansBeforeRewriteRoot.Store(reachabilityScans.Load())
		}
	})
	db.testCheckpointAfterPoisonPreflightHook = func() {
		if clearedCache.CompareAndSwap(false, true) {
			clearRewritePlanLiveBytesCacheForTest(db)
		}
	}
	t.Cleanup(func() {
		db.testCheckpointAfterPoisonPreflightHook = nil
		unregRoot()
		unregReach()
		unregLive()
	})

	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                           CompactStorageFull,
		DisableZeroByteValueLogCleanup: true,
	})
	if err != nil {
		closeNoErr(t, db)
		t.Fatalf("CompactStorage: %v", err)
	}
	if !clearedCache.Load() {
		closeNoErr(t, db)
		t.Fatalf("expected checkpoint hook to clear live-bytes cache")
	}
	if !enteredRewriteRoot.Load() {
		closeNoErr(t, db)
		t.Fatalf("expected rewrite phase to scan roots")
	}
	if got := liveScans.Load(); got != 0 {
		closeNoErr(t, db)
		t.Fatalf("live-estimate scans=%d want 0 (precomputed audit should skip fresh scan)", got)
	}
	if got := scansBeforeRewriteRoot.Load(); got != 1 {
		closeNoErr(t, db)
		t.Fatalf("maintenanceReachabilityScan calls before rewrite root scan=%d want 1", got)
	}
	if stats.ValueLogRewrite.SourceSegmentsRequested != controlRewrite.SourceSegmentsRequested ||
		stats.ValueLogRewrite.RecordsCopied != controlRewrite.RecordsCopied ||
		stats.ValueLogRewrite.ValueBytesCopied != controlRewrite.ValueBytesCopied {
		closeNoErr(t, db)
		t.Fatalf("rewrite stats mismatch vs fresh scan: got=%+v want=%+v", stats.ValueLogRewrite, controlRewrite)
	}
	closeNoErr(t, db)

	reopened, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer closeNoErr(t, reopened)
	gotKV := readAllLiveKVForParity(t, reopened)
	assertKVParity(t, gotKV, wantKV)
	assertKVParity(t, gotKV, controlGot)
}

func TestCompactStoragePrecomputedRewrite_MatchingTokenSkipsRootAndReferencedAfterScans(t *testing.T) {
	db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
	defer closeNoErr(t, db)

	// Capture a valid audit and force an empty source selection to verify that
	// matching StateToken skips both live-byte estimation and referencedAfter scans.
	opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
	session := &compactStorageAuditSession{}
	var auditStats CompactStorageStats
	if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
		t.Fatalf("populateCompactStorageAudit: %v", err)
	}
	token, ok := db.StateToken()
	if !ok {
		t.Fatal("StateToken unavailable")
	}
	precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
	if precomputed == nil || len(precomputed.sourceFileIDs) == 0 {
		t.Fatalf("expected non-empty precomputed audit, got %+v", precomputed)
	}
	// Replace sourceFileIDs with a single unreferenced-by-any-root ID check via
	// an untouched collection root hint to confirm root-hint reuse with cold cache.
	clearRewritePlanLiveBytesCacheForTest(db)
	userRootID := db.State().RootPageID
	fakeUnmatchedID := uint32(999_999)
	precomputed.referencedSegmentsByRoot = map[uint64]map[uint32]struct{}{
		userRootID: {fakeUnmatchedID: {}},
	}

	var (
		liveScans         atomic.Uint64
		reachabilityScans atomic.Uint64
		rootsScanned      atomic.Uint64
	)
	unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
	unregReach := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		reachabilityScans.Add(1)
	})
	unregRoot := registerValueLogRewriteScanRootHook(func(rootID uint64) {
		if rootID == userRootID {
			rootsScanned.Add(1)
		}
	})
	t.Cleanup(func() {
		unregRoot()
		unregReach()
		unregLive()
	})

	rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
	rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
	rewriteOpts.compressionTier = compresspolicy.TierColdCompact
	rewriteOpts.precomputedAudit = precomputed

	rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
	if err != nil {
		t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
	}
	if rwStats.RecordsCopied != 0 {
		t.Fatalf("expected 0 records copied when root hint excluded user root, got %d", rwStats.RecordsCopied)
	}
	if liveScans.Load() != 0 {
		t.Fatalf("live-estimate scans=%d want 0", liveScans.Load())
	}
	if rootsScanned.Load() != 0 {
		t.Fatalf("user root scanned=%d want 0 (precomputed root hint should skip it)", rootsScanned.Load())
	}
	if reachabilityScans.Load() != 0 {
		t.Fatalf("maintenanceReachabilityScan calls=%d want 0 (referencedAfter should reuse verified audit)", reachabilityScans.Load())
	}
}

func TestCompactStoragePrecomputedRewrite_WarmCacheStatsEachFileOnce(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir: dir,
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionBlock,
			BlockCodec:  ValueLogBlockZSTD,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	const numSealed = 16
	b := db.NewBatch().(*Batch)
	for seq := uint32(1); seq <= numSealed; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, 0, seq, uint64(seq)*10_000, 8, func(i int) []byte {
			return bytes.Repeat([]byte{byte('a' + (int(seq)+i)%23)}, 256)
		})
		// Keep 2 live and 6 stale per sealed segment (75% stale).
		for i := 0; i < 2; i++ {
			if err := b.SetPointer([]byte(fmt.Sprintf("warm-%02d-%02d", seq, i)), ptrs[i]); err != nil {
				closeNoErr(t, b)
				t.Fatalf("SetPointer: %v", err)
			}
		}
	}
	activePtrs := appendPointersInNewSegment(t, dir, 0, numSealed+1, 900_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("z"), 256)
	})
	if err := b.SetPointer([]byte("warm-active"), activePtrs[0]); err != nil {
		closeNoErr(t, b)
		t.Fatalf("SetPointer active: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		closeNoErr(t, b)
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	const wantFiles = uint64(numSealed + 1)
	var statCalls atomic.Uint64
	unregStat := registerFileSizeHook(func(uint32) { statCalls.Add(1) })
	t.Cleanup(unregStat)

	opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
	session := &compactStorageAuditSession{}
	var auditStats CompactStorageStats
	if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
		t.Fatalf("populateCompactStorageAudit: %v", err)
	}
	token, ok := db.StateToken()
	if !ok {
		t.Fatal("StateToken unavailable")
	}
	// Audit planning + capture must stat each local value-log file at most once
	// across ALL fileSize calls (including selection and selected accounting).
	precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
	if precomputed == nil || len(precomputed.sourceFileIDs) != numSealed {
		t.Fatalf("expected %d source segments, got %+v", numSealed, precomputed)
	}
	if got := statCalls.Load(); got != wantFiles {
		t.Fatalf("audit+capture fileSize calls=%d want %d (once per file)", got, wantFiles)
	}

	// Warm-cache rewrite validation + BytesBefore + sourceSegmentBytes +
	// snapshot root-hint check must stat each value-log file at most once
	// (captured before post-commit GC/retirement).
	statCalls.Store(0)
	var (
		preScanStats atomic.Uint64
		enteredScan  atomic.Bool
	)
	unregRoot := registerValueLogRewriteScanRootHook(func(uint64) {
		if enteredScan.CompareAndSwap(false, true) {
			preScanStats.Store(statCalls.Load())
		}
	})
	t.Cleanup(unregRoot)
	var liveScans atomic.Uint64
	unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
	t.Cleanup(unregLive)
	rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
	rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
	rewriteOpts.compressionTier = compresspolicy.TierColdCompact
	rewriteOpts.precomputedAudit = precomputed

	rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
	if err != nil {
		t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
	}
	if !enteredScan.Load() {
		t.Fatal("expected rewrite to scan user root")
	}
	if got := preScanStats.Load(); got != wantFiles {
		t.Fatalf("warm-cache rewrite pre-scan fileSize calls=%d want %d (once per file, not multiplied)", got, wantFiles)
	}
	if liveScans.Load() != 0 {
		t.Fatalf("live-estimate scans=%d want 0", liveScans.Load())
	}
	if rwStats.SourceSegmentsRequested != numSealed || rwStats.RecordsCopied == 0 {
		t.Fatalf("unexpected warm-cache rewrite stats: %+v", rwStats)
	}
}

func TestCompactStoragePrecomputedRewrite_WarmCacheSkipsLeafLogStats(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionBlock,
			BlockCodec:  ValueLogBlockZSTD,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	t.Cleanup(func() { closeNoErr(t, leafLog) })
	t.Cleanup(func() { closeNoErr(t, db) })

	// Create ordinary value-log segments (2 sealed 75%-stale + 1 active).
	const numSealed = 2
	b := db.NewBatch().(*Batch)
	for seq := uint32(1); seq <= numSealed; seq++ {
		ptrs := appendPointersInNewSegment(t, dir, 0, seq, uint64(seq)*10_000, 8, func(i int) []byte {
			return bytes.Repeat([]byte{byte('a' + (int(seq)+i)%23)}, 256)
		})
		for i := 0; i < 2; i++ {
			if err := b.SetPointer([]byte(fmt.Sprintf("mix-%02d-%02d", seq, i)), ptrs[i]); err != nil {
				closeNoErr(t, b)
				t.Fatalf("SetPointer: %v", err)
			}
		}
	}
	activePtrs := appendPointersInNewSegment(t, dir, 0, numSealed+1, 900_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("z"), 256)
	})
	if err := b.SetPointer([]byte("mix-active"), activePtrs[0]); err != nil {
		closeNoErr(t, b)
		t.Fatalf("SetPointer active: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		closeNoErr(t, b)
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	// Write outer-leaf keys so leaf_vlog segments exist in ValueLogSet.
	writeLeafGenerationKeys(t, db, "mix-leaf", 1024, 'l')
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	var valueFiles, leafFiles uint64
	if set := db.valueLogManager.CurrentSetNoRefresh(); set != nil {
		for id := range set.Files {
			lane, _ := valuelog.DecodeFileID(id)
			if lane == rewriteLeafLogLaneID {
				leafFiles++
			} else {
				valueFiles++
			}
		}
		_ = db.valueLogManager.Release(set)
	}
	if leafFiles == 0 || valueFiles != numSealed+1 {
		t.Fatalf("expected mixed set with leafFiles>0 and valueFiles=%d, got leafFiles=%d valueFiles=%d", numSealed+1, leafFiles, valueFiles)
	}

	var valueStats, leafStats atomic.Uint64
	unregStat := registerFileSizeHook(func(id uint32) {
		lane, _ := valuelog.DecodeFileID(id)
		if lane == rewriteLeafLogLaneID {
			leafStats.Add(1)
		} else {
			valueStats.Add(1)
		}
	})
	t.Cleanup(unregStat)

	opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
	session := &compactStorageAuditSession{}
	in, raw, _, _, err := db.compactStorageSharedAuditWithStalePolicy(context.Background(), opts, session, opts.AllowStaleAuditSnapshot)
	if err != nil {
		t.Fatalf("compactStorageSharedAuditWithStalePolicy: %v", err)
	}
	defer in.close()
	coldIntent := db.compressPolicyIntent(compresspolicy.TierColdCompact)
	rewritePlanOpts := compactStorageRewritePlanOptions(opts, in.protectedPaths)
	rewritePlanOpts.compressionTier = compresspolicy.TierColdCompact
	rewritePlanOpts.promotionIntent = &coldIntent
	rewritePlan, selectionActiveIDs, selectionFileSizes, selectionActiveIDsValid, err := db.compactStorageRewritePlanFromAuditWithActive(
		context.Background(),
		rewritePlanOpts,
		in.snap.state.ValueLogSet,
		raw.valueLogLiveBytesBySegment,
	)
	if err != nil {
		t.Fatalf("compactStorageRewritePlanFromAuditWithActive: %v", err)
	}
	session.selectionActiveIDs = selectionActiveIDs
	session.selectionFileSizes = selectionFileSizes
	session.selectionActiveIDsValid = selectionActiveIDsValid
	token, ok := db.StateToken()
	if !ok {
		t.Fatal("StateToken unavailable")
	}
	precomputed := db.capturePrecomputedValueLogRewriteAudit(session, rewritePlan, token)
	if precomputed == nil || len(precomputed.sourceFileIDs) != numSealed {
		t.Fatalf("expected %d source segments, got %+v", numSealed, precomputed)
	}
	if got := leafStats.Load(); got != 0 {
		t.Fatalf("audit+capture leaf-log fileSize calls=%d want 0 (leafFiles=%d)", got, leafFiles)
	}
	if got := valueStats.Load(); got != valueFiles {
		t.Fatalf("audit+capture value-log fileSize calls=%d want %d (once per file)", got, valueFiles)
	}

	valueStats.Store(0)
	leafStats.Store(0)
	var (
		preScanValueStats atomic.Uint64
		preScanLeafStats  atomic.Uint64
		enteredScan       atomic.Bool
	)
	unregRoot := registerValueLogRewriteScanRootHook(func(uint64) {
		if enteredScan.CompareAndSwap(false, true) {
			preScanValueStats.Store(valueStats.Load())
			preScanLeafStats.Store(leafStats.Load())
		}
	})
	t.Cleanup(unregRoot)
	var liveScans atomic.Uint64
	unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
	t.Cleanup(unregLive)
	rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
	rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
	rewriteOpts.compressionTier = compresspolicy.TierColdCompact
	rewriteOpts.precomputedAudit = precomputed

	rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
	if err != nil {
		t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
	}
	if !enteredScan.Load() {
		t.Fatal("expected rewrite to scan root")
	}
	if got := preScanLeafStats.Load(); got != 0 {
		t.Fatalf("rewrite pre-scan leaf-log fileSize calls=%d want 0 (leafFiles=%d)", got, leafFiles)
	}
	if got := preScanValueStats.Load(); got != valueFiles {
		t.Fatalf("rewrite pre-scan value-log fileSize calls=%d want %d (once per file)", got, valueFiles)
	}
	if liveScans.Load() != 0 {
		t.Fatalf("live-estimate scans=%d want 0", liveScans.Load())
	}
	if rwStats.SourceSegmentsRequested != numSealed || rwStats.RecordsCopied == 0 {
		t.Fatalf("unexpected mixed rewrite stats: %+v", rwStats)
	}
}

func TestCompactStoragePrecomputedRewrite_MismatchedStateTokenFallsBackSafely(t *testing.T) {
	t.Run("stale-token-direct-rewrite", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		staleToken, ok := db.StateToken()
		if !ok {
			t.Fatal("StateToken unavailable")
		}
		stalePrecomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, staleToken)
		if stalePrecomputed == nil {
			t.Fatal("expected non-nil precomputed audit")
		}
		// Intentionally give the stale audit an empty source list so we can
		// prove rewrite fell back to a fresh scan rather than trusting it.
		stalePrecomputed.sourceFileIDs = nil

		// Mutate DB state: add a new live key in a new segment (advancing StateToken
		// and ValueLogSet).
		newPtrs := appendPointersInNewSegment(t, dir, 0, 3, 560_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("m"), 256)
		})
		if err := db.RefreshValueLogSet(); err != nil {
			closeNoErr(t, db)
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		b := db.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("post-audit-live"), newPtrs[0]); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("SetPointer post-audit-live: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = stalePrecomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (stale token must fall back to fresh scan)", liveScans.Load())
		}
		if rwStats.RecordsCopied == 0 || rwStats.SourceSegmentsRequested == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected fresh fallback scan to rewrite stale segment, got %+v", rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("refreshed-file-set-same-state-token", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}
		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil || len(precomputed.sourceFileIDs) == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected non-empty precomputed audit, got %+v", precomputed)
		}
		// Force empty precomputed source selection so fresh fallback is proven by
		// both liveScans == 1 and rewritten records.
		precomputed.sourceFileIDs = nil

		// Add a new segment and refresh the value-log set WITHOUT committing a
		// batch so StateToken remains strictly equal.
		appendPointersInNewSegment(t, dir, 0, 3, 560_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("r"), 256)
		})
		if err := db.RefreshValueLogSet(); err != nil {
			closeNoErr(t, db)
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		afterToken, ok := db.StateToken()
		if !ok || afterToken != token {
			closeNoErr(t, db)
			t.Fatalf("expected StateToken unchanged after RefreshValueLogSet: before=%+v after=%+v ok=%v", token, afterToken, ok)
		}

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (refreshed file set must fall back)", liveScans.Load())
		}
		if rwStats.RecordsCopied == 0 || rwStats.SourceSegmentsRequested == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected fresh fallback scan to rewrite stale segment, got %+v", rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("changed-file-size-same-state-token", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}
		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil || len(precomputed.sourceFileIDs) == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected non-empty precomputed audit, got %+v", precomputed)
		}
		precomputed.sourceFileIDs = nil

		// Append a valid framed record directly to the active segment file on
		// disk without refreshing the set or committing a batch, so file identity
		// and StateToken remain identical while file size increases.
		_, extraPath, _ := appendPointersInUnregisteredNewSegment(t, t.TempDir(), 0, 2, 560_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("s"), 256)
		})
		extraBytes, err := os.ReadFile(extraPath)
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("read extra record: %v", err)
		}
		seg2Path := filepath.Join(ValueLogDirPath(dir), "value-l0-000002.log")
		f, err := os.OpenFile(seg2Path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("open seg2 for append: %v", err)
		}
		if _, err := f.Write(extraBytes); err != nil {
			_ = f.Close()
			closeNoErr(t, db)
			t.Fatalf("append seg2: %v", err)
		}
		if err := f.Close(); err != nil {
			closeNoErr(t, db)
			t.Fatalf("close seg2: %v", err)
		}
		afterToken, ok := db.StateToken()
		if !ok || afterToken != token {
			closeNoErr(t, db)
			t.Fatalf("expected StateToken unchanged after file size change: before=%+v after=%+v ok=%v", token, afterToken, ok)
		}

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (changed file size must fall back)", liveScans.Load())
		}
		if rwStats.RecordsCopied == 0 || rwStats.SourceSegmentsRequested == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected fresh fallback scan to rewrite stale segment, got %+v", rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("promoted-current-writable-same-state-token", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}
		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil || len(precomputed.sourceFileIDs) == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected non-empty precomputed audit, got %+v", precomputed)
		}
		sourceID := precomputed.sourceFileIDs[0]

		// Promote the already-registered audited source segment to current
		// writable in place without changing its file pointer, size, protected
		// paths, or StateToken.
		if err := db.valueLogManager.PromoteCurrentWritableReplacing(sourceID, 0); err != nil {
			closeNoErr(t, db)
			t.Fatalf("PromoteCurrentWritableReplacing(%d): %v", sourceID, err)
		}
		afterToken, ok := db.StateToken()
		if !ok || afterToken != token {
			closeNoErr(t, db)
			t.Fatalf("expected StateToken unchanged after promotion: before=%+v after=%+v ok=%v", token, afterToken, ok)
		}

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (promoted active source must fall back)", liveScans.Load())
		}
		if rwStats.RecordsCopied != 0 || rwStats.SourceSegmentsRequested != 0 {
			closeNoErr(t, db)
			t.Fatalf("expected promoted active source segment %d to be excluded, got %+v", sourceID, rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("demoted-active-segment-same-state-token", func(t *testing.T) {
		dir := t.TempDir()
		db, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		// Three segments in lane 0: seg1 and seg2 are both 75% stale (eligible
		// once sealed), seg3 is the highest sequence (active by sequence).
		seg1Ptrs := appendPointersInNewSegment(t, dir, 0, 1, 360_000, 64, func(i int) []byte {
			return bytes.Repeat([]byte{byte('a' + i%23)}, 256)
		})
		seg2Ptrs := appendPointersInNewSegment(t, dir, 0, 2, 460_000, 64, func(i int) []byte {
			return bytes.Repeat([]byte{byte('b' + i%23)}, 256)
		})
		seg3Ptrs := appendPointersInNewSegment(t, dir, 0, 3, 560_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("z"), 256)
		})
		b := db.NewBatch().(*Batch)
		for i := 0; i < 16; i++ {
			if err := b.SetPointer([]byte(fmt.Sprintf("seg1-live-%02d", i)), seg1Ptrs[i]); err != nil {
				closeNoErr(t, b)
				closeNoErr(t, db)
				t.Fatalf("SetPointer seg1 %d: %v", i, err)
			}
			if err := b.SetPointer([]byte(fmt.Sprintf("seg2-live-%02d", i)), seg2Ptrs[i]); err != nil {
				closeNoErr(t, b)
				closeNoErr(t, db)
				t.Fatalf("SetPointer seg2 %d: %v", i, err)
			}
		}
		if err := b.SetPointer([]byte("seg3-live"), seg3Ptrs[0]); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("SetPointer seg3: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)
		if err := db.RefreshValueLogSet(); err != nil {
			closeNoErr(t, db)
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		seg1ID := seg1Ptrs[0].FileID
		seg2ID := seg2Ptrs[0].FileID
		seg3ID := seg3Ptrs[0].FileID
		// Mark seg2 current-writable before audit so audit excludes seg2 and
		// selects only seg1.
		if err := db.valueLogManager.PromoteCurrentWritableReplacing(seg2ID, seg3ID); err != nil {
			closeNoErr(t, db)
			t.Fatalf("PromoteCurrentWritableReplacing(seg2, seg3): %v", err)
		}

		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}
		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil || len(precomputed.sourceFileIDs) != 1 || precomputed.sourceFileIDs[0] != seg1ID {
			closeNoErr(t, db)
			t.Fatalf("expected audit to select only seg1 (%d), got %+v", seg1ID, precomputed)
		}

		// Demote/seal seg2 and promote seg3 in place without changing file
		// pointers, sizes, protected paths, or StateToken.
		if err := db.valueLogManager.PromoteCurrentWritableReplacing(seg3ID, seg2ID); err != nil {
			closeNoErr(t, db)
			t.Fatalf("PromoteCurrentWritableReplacing(seg3, seg2): %v", err)
		}
		afterToken, ok := db.StateToken()
		if !ok || afterToken != token {
			closeNoErr(t, db)
			t.Fatalf("expected StateToken unchanged after demotion: before=%+v after=%+v ok=%v", token, afterToken, ok)
		}

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (demoted active segment must fall back)", liveScans.Load())
		}
		if rwStats.SourceSegmentsRequested != 2 || rwStats.RecordsCopied != 32 {
			closeNoErr(t, db)
			t.Fatalf("expected fresh selection to rewrite both seg1 and seg2 (2 segs, 32 records), got %+v", rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("promoted-between-selection-and-capture-same-state-token", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		if len(auditStats.ValueLogRewritePlan.SourceFileIDs) == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected non-empty rewrite plan, got %+v", auditStats.ValueLogRewritePlan)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}
		sourceID := auditStats.ValueLogRewritePlan.SourceFileIDs[0]

		// Promote the selected source segment AFTER populateCompactStorageAudit
		// and BEFORE capturePrecomputedValueLogRewriteAudit, without changing
		// file pointers, sizes, protected paths, or StateToken.
		if err := db.valueLogManager.PromoteCurrentWritableReplacing(sourceID, 0); err != nil {
			closeNoErr(t, db)
			t.Fatalf("PromoteCurrentWritableReplacing(%d): %v", sourceID, err)
		}
		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil {
			closeNoErr(t, db)
			t.Fatal("expected non-nil precomputed audit")
		}
		afterToken, ok := db.StateToken()
		if !ok || afterToken != token {
			closeNoErr(t, db)
			t.Fatalf("expected StateToken unchanged after promotion: before=%+v after=%+v ok=%v", token, afterToken, ok)
		}

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (promotion between selection and capture must fall back)", liveScans.Load())
		}
		if rwStats.RecordsCopied != 0 || rwStats.SourceSegmentsRequested != 0 {
			closeNoErr(t, db)
			t.Fatalf("expected promoted segment %d to be excluded by fresh selection, got %+v", sourceID, rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("size-changed-between-selection-and-capture-same-state-token", func(t *testing.T) {
		dir := t.TempDir()
		db, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		// Three segments in lane 0:
		// - seg1 is 75% stale (selected, keeping initial plan non-empty)
		// - seg2 is 0% stale initially (excluded by audit until it grows)
		// - seg3 is highest sequence (active)
		seg1Ptrs := appendPointersInNewSegment(t, dir, 0, 1, 360_000, 64, func(i int) []byte {
			return bytes.Repeat([]byte{byte('a' + i%23)}, 256)
		})
		seg2Ptrs := appendPointersInNewSegment(t, dir, 0, 2, 460_000, 16, func(i int) []byte {
			return bytes.Repeat([]byte{byte('b' + i%23)}, 256)
		})
		seg3Ptrs := appendPointersInNewSegment(t, dir, 0, 3, 560_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("z"), 256)
		})
		b := db.NewBatch().(*Batch)
		for i := 0; i < 16; i++ {
			if err := b.SetPointer([]byte(fmt.Sprintf("seg1-live-%02d", i)), seg1Ptrs[i]); err != nil {
				closeNoErr(t, b)
				closeNoErr(t, db)
				t.Fatalf("SetPointer seg1 %d: %v", i, err)
			}
			if err := b.SetPointer([]byte(fmt.Sprintf("seg2-live-%02d", i)), seg2Ptrs[i]); err != nil {
				closeNoErr(t, b)
				closeNoErr(t, db)
				t.Fatalf("SetPointer seg2 %d: %v", i, err)
			}
		}
		if err := b.SetPointer([]byte("seg3-live"), seg3Ptrs[0]); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("SetPointer seg3: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			closeNoErr(t, b)
			closeNoErr(t, db)
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)
		if err := db.RefreshValueLogSet(); err != nil {
			closeNoErr(t, db)
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		seg1ID := seg1Ptrs[0].FileID
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		if len(auditStats.ValueLogRewritePlan.SourceFileIDs) != 1 || auditStats.ValueLogRewritePlan.SourceFileIDs[0] != seg1ID {
			closeNoErr(t, db)
			t.Fatalf("expected initial plan to select only seg1 (%d), got %+v", seg1ID, auditStats.ValueLogRewritePlan)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}

		// Grow seg2 AFTER populateCompactStorageAudit and BEFORE
		// capturePrecomputedValueLogRewriteAudit by appending 48 stale valid
		// framed records (making seg2 ~75% stale) without changing StateToken,
		// file pointers, active IDs, or protected paths.
		_, extraPath, _ := appendPointersInUnregisteredNewSegment(t, t.TempDir(), 0, 2, 700_000, 48, func(i int) []byte {
			return bytes.Repeat([]byte{byte('c' + i%23)}, 256)
		})
		extraBytes, err := os.ReadFile(extraPath)
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("read extra records: %v", err)
		}
		seg2Path := filepath.Join(ValueLogDirPath(dir), "value-l0-000002.log")
		f, err := os.OpenFile(seg2Path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("open seg2 for append: %v", err)
		}
		if _, err := f.Write(extraBytes); err != nil {
			_ = f.Close()
			closeNoErr(t, db)
			t.Fatalf("append seg2: %v", err)
		}
		if err := f.Close(); err != nil {
			closeNoErr(t, db)
			t.Fatalf("close seg2: %v", err)
		}

		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil {
			closeNoErr(t, db)
			t.Fatal("expected non-nil precomputed audit")
		}
		afterToken, ok := db.StateToken()
		if !ok || afterToken != token {
			closeNoErr(t, db)
			t.Fatalf("expected StateToken unchanged after seg2 growth: before=%+v after=%+v ok=%v", token, afterToken, ok)
		}

		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, compactStorageOnlineRewriteProtectedPaths(opts))
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (size change between selection and capture must fall back)", liveScans.Load())
		}
		if rwStats.SourceSegmentsRequested != 2 || rwStats.RecordsCopied != 32 {
			closeNoErr(t, db)
			t.Fatalf("expected fresh selection to rewrite both seg1 and seg2 (2 segs, 32 records), got %+v", rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("protected-path-mismatch", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
		session := &compactStorageAuditSession{}
		var auditStats CompactStorageStats
		if _, err := db.populateCompactStorageAudit(context.Background(), opts, &auditStats, true, nil, nil, session); err != nil {
			closeNoErr(t, db)
			t.Fatalf("populateCompactStorageAudit: %v", err)
		}
		token, ok := db.StateToken()
		if !ok {
			closeNoErr(t, db)
			t.Fatal("StateToken unavailable")
		}
		precomputed := db.capturePrecomputedValueLogRewriteAudit(session, auditStats.ValueLogRewritePlan, token)
		if precomputed == nil || len(precomputed.sourceFileIDs) == 0 {
			closeNoErr(t, db)
			t.Fatalf("expected non-empty precomputed audit, got %+v", precomputed)
		}
		wantKV := readAllLiveKVForParity(t, db)
		clearRewritePlanLiveBytesCacheForTest(db)

		// Protect the candidate segment after audit so hash mismatch forces fallback.
		seg1Path := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
		var liveScans atomic.Uint64
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		rewriteOpts := compactStorageRewritePlanOptions(opts, []string{seg1Path})
		rewriteOpts.LocalityPolicy = ValueLogRewriteLocalityGrouped
		rewriteOpts.compressionTier = compresspolicy.TierColdCompact
		rewriteOpts.precomputedAudit = precomputed

		rwStats, err := db.valueLogRewriteOnlineWithOwner(context.Background(), rewriteOpts, true, nil)
		unregLive()
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("valueLogRewriteOnlineWithOwner: %v", err)
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (protected-path mismatch must fall back)", liveScans.Load())
		}
		if rwStats.RecordsCopied != 0 {
			closeNoErr(t, db)
			t.Fatalf("expected protected segment to be skipped, got %+v", rwStats)
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})

	t.Run("compact-storage-checkpoint-mutation", func(t *testing.T) {
		db := openCompactStorageRewritePolicyFixture(t, 16, 48, 256)
		dir := db.dir
		var (
			liveScans atomic.Uint64
			mutated   atomic.Bool
		)
		unregLive := registerRewritePlanLiveEstimateHook(func() { liveScans.Add(1) })
		db.testCheckpointAfterPoisonPreflightHook = func() {
			if mutated.CompareAndSwap(false, true) {
				clearRewritePlanLiveBytesCacheForTest(db)
				b := db.NewBatch().(*Batch)
				if err := b.Set([]byte("during-checkpoint"), []byte(fmt.Sprintf("%064d", 1))); err != nil {
					t.Errorf("Set during checkpoint: %v", err)
				}
				if err := b.Write(); err != nil {
					t.Errorf("Write during checkpoint: %v", err)
				}
				_ = b.Close()
			}
		}
		t.Cleanup(func() {
			db.testCheckpointAfterPoisonPreflightHook = nil
			unregLive()
		})

		_, err := db.CompactStorage(context.Background(), CompactStorageOptions{
			Mode:                           CompactStorageFull,
			DisableZeroByteValueLogCleanup: true,
		})
		if err != nil {
			closeNoErr(t, db)
			t.Fatalf("CompactStorage: %v", err)
		}
		if !mutated.Load() {
			closeNoErr(t, db)
			t.Fatal("expected checkpoint hook to mutate DB state")
		}
		if liveScans.Load() != 1 {
			closeNoErr(t, db)
			t.Fatalf("live-estimate scans=%d want 1 (state mutation must fail closed to fresh scan)", liveScans.Load())
		}
		wantKV := readAllLiveKVForParity(t, db)
		if _, ok := wantKV["during-checkpoint"]; !ok {
			closeNoErr(t, db)
			t.Fatal("missing key written during checkpoint")
		}
		closeNoErr(t, db)

		reopened, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer closeNoErr(t, reopened)
		assertKVParity(t, readAllLiveKVForParity(t, reopened), wantKV)
	})
}
