package db

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
)

func TestLeafGenerationSealedCount_TracksLifecycleAndReopen(t *testing.T) {
	var nilDB *DB
	if got := nilDB.LeafGenerationSealedCount(); got != 0 {
		t.Fatalf("nil DB LeafGenerationSealedCount=%d, want 0", got)
	}

	database, leafLog := openLeafGenerationGCTestDB(t)
	assertMatchesDebt := func(label string) int {
		t.Helper()
		want, _ := database.LeafGenerationSealedDebt()
		got := database.LeafGenerationSealedCount()
		if got != want {
			t.Fatalf("%s: LeafGenerationSealedCount=%d, want LeafGenerationSealedDebt gens=%d", label, got, want)
		}
		return got
	}

	if got := assertMatchesDebt("empty"); got != 0 {
		t.Fatalf("empty DB LeafGenerationSealedCount=%d, want 0", got)
	}

	writeLeafGenerationKeys(t, database, "cnt", 256, 'a')
	if got := assertMatchesDebt("after gen1 writes"); got != 0 {
		t.Fatalf("after gen1 writes LeafGenerationSealedCount=%d, want 0", got)
	}

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	writeLeafGenerationKeys(t, database, "cnt", 256, 'b')
	if got := assertMatchesDebt("after gen2 overwrite"); got != 1 {
		t.Fatalf("after gen2 overwrite LeafGenerationSealedCount=%d, want 1", got)
	}

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	writeLeafGenerationKeys(t, database, "cnt", 256, 'c')
	if got := assertMatchesDebt("after gen3 overwrite"); got != 2 {
		t.Fatalf("after gen3 overwrite LeafGenerationSealedCount=%d, want 2", got)
	}

	// Concurrent reads during seal + GC must remain race-free.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = database.LeafGenerationSealedCount()
			}
		}
	}()

	sealed, detachedStamp, err := database.sealCompactStorageCurrentLeafGenerationWithStamp(nil)
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("sealCompactStorageCurrentLeafGenerationWithStamp: %v", err)
	}
	if !sealed {
		close(stop)
		wg.Wait()
		t.Fatalf("expected current generation to seal")
	}
	if !detachedStamp.valid || detachedStamp.leafGenerationStateVersion == 0 {
		close(stop)
		wg.Wait()
		t.Fatalf("expected valid non-zero detached stamp, got %+v", detachedStamp)
	}
	if got := assertMatchesDebt("after seal"); got != 3 {
		close(stop)
		wg.Wait()
		t.Fatalf("after seal LeafGenerationSealedCount=%d, want 3", got)
	}

	gcStats, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if gcStats.GenerationsDeleted == 0 {
		t.Fatalf("expected GC to delete dead sealed generations, stats=%+v", gcStats)
	}
	afterGC := assertMatchesDebt("after gc")
	if afterGC >= 3 {
		t.Fatalf("expected sealed count to drop after GC, got %d", afterGC)
	}

	dir := database.dir
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	wantReopened, _ := reopened.LeafGenerationSealedDebt()
	if got := reopened.LeafGenerationSealedCount(); got != wantReopened {
		t.Fatalf("reopened LeafGenerationSealedCount=%d, want %d", got, wantReopened)
	}
}

func TestLeafGenerationSealedCount_SyncsOnPublishLeafGenerationState(t *testing.T) {
	database, _ := openLeafGenerationGCTestDB(t)
	database.mu.Lock()
	database.leafGenerationManifest = &leafGenerationManifest{
		Version:             leafGenerationManifestVersion,
		ManifestRevision:    1,
		CurrentGenerationID: 3,
		NextGenerationID:    4,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateSealed, FileIDs: []uint32{101}},
			{GenerationID: 2, State: leafGenerationStateRetiring, FileIDs: []uint32{102}},
			{GenerationID: 3, State: leafGenerationStateWritable, FileIDs: []uint32{103}},
		},
	}
	database.mu.Unlock()
	if err := database.publishLeafGenerationState(false); err != nil {
		t.Fatalf("publishLeafGenerationState: %v", err)
	}
	if got := database.LeafGenerationSealedCount(); got != 1 {
		t.Fatalf("LeafGenerationSealedCount=%d, want 1", got)
	}
	if got := database.leafGenerationRetiringCount.Load(); got != 1 {
		t.Fatalf("leafGenerationRetiringCount=%d, want 1", got)
	}
}

type countingDetachingLeafLog struct {
	LeafPageLog
	mu             sync.Mutex
	extra          []LeafPageLogSegment
	extraCreated   []LeafPageLogSegment
	seq            *leafLogSeqAllocator
	detachCalls    atomic.Int64
	currentCalls   atomic.Int64
	lastDetachedID uint32
}

func (l *countingDetachingLeafLog) ReserveLeafPageLogSequence(floor uint32) (uint32, error) {
	l.mu.Lock()
	if l.seq == nil {
		l.seq = newLeafLogSeqAllocator(floor)
	}
	seq := l.seq
	l.mu.Unlock()
	return seq.ReserveLeafPageLogSequence(floor)
}

func (l *countingDetachingLeafLog) CreatedLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	base, err := leafPageLogCreatedSegments(l.LeafPageLog)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.extraCreated) == 0 {
		return base, nil
	}
	out := make([]LeafPageLogSegment, 0, len(base)+len(l.extraCreated))
	out = append(out, base...)
	out = append(out, l.extraCreated...)
	return out, nil
}

func (l *countingDetachingLeafLog) MarkLeafPageLogSegmentsRegistered(segments []LeafPageLogSegment) {
	markLeafPageLogSegmentsRegistered(l.LeafPageLog, segments)
}

func (l *countingDetachingLeafLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	l.currentCalls.Add(1)
	base, err := leafPageLogCurrentSegments(l.LeafPageLog)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.extra) == 0 {
		return base, nil
	}
	out := make([]LeafPageLogSegment, 0, len(base)+len(l.extra))
	out = append(out, base...)
	out = append(out, l.extra...)
	return out, nil
}

func (l *countingDetachingLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.detachCalls.Add(1)
	l.mu.Lock()
	kept := l.extra[:0]
	for _, seg := range l.extra {
		if rawID, ok := rawLeafGenerationFileID(seg.FileID); ok {
			if _, drop := sealedRawFileIDs[rawID]; drop {
				l.lastDetachedID = rawID
				continue
			}
		}
		kept = append(kept, seg)
	}
	l.extra = kept
	keptCreated := l.extraCreated[:0]
	for _, seg := range l.extraCreated {
		if rawID, ok := rawLeafGenerationFileID(seg.FileID); ok {
			if _, drop := sealedRawFileIDs[rawID]; drop {
				l.lastDetachedID = rawID
				continue
			}
		}
		keptCreated = append(keptCreated, seg)
	}
	l.extraCreated = keptCreated
	l.mu.Unlock()
	return detachSealedLeafPageLogSegments(l.LeafPageLog, sealedRawFileIDs)
}

func TestDetachCompactStorageSealedLeafWriters_NoCloneAndSkipsNonActive(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "det", 256, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	raw1 := page.ValueLogSegmentID(fileID1)

	// With zero sealed/retiring generations, detach must return early without
	// snapshotting either current or created segments.
	earlyWrapper := &countingDetachingLeafLog{LeafPageLog: leafLog}
	database.SetLeafPageLog(earlyWrapper)
	if detached, err := database.detachCompactStorageSealedLeafWriters(); err != nil {
		t.Fatalf("detachCompactStorageSealedLeafWriters (no debt): %v", err)
	} else if detached {
		t.Fatalf("expected detached=false when manifest has no sealed/retiring files")
	}
	if got := earlyWrapper.currentCalls.Load(); got != 0 {
		t.Fatalf("expected 0 currentCalls when manifest has no sealed/retiring files, got %d", got)
	}
	database.SetLeafPageLog(leafLog)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "det", 256, 'b')
	// Seal current generation so gen1 and gen2 are both sealed, and no active
	// segment is sealed.
	sealed, s1, err := database.sealCompactStorageCurrentLeafGenerationWithStamp(nil)
	if err != nil {
		t.Fatalf("sealCompactStorageCurrentLeafGenerationWithStamp: %v", err)
	}
	if !sealed || !s1.valid || s1.leafGenerationStateVersion == 0 {
		t.Fatalf("expected sealed=true valid stamp, got sealed=%v stamp=%+v", sealed, s1)
	}

	wrapper := &countingDetachingLeafLog{LeafPageLog: leafLog}
	database.SetLeafPageLog(wrapper)

	// Replacing the leaf writer producer via SetLeafPageLog must invalidate the
	// detach stamp even when LeafGenerationStateVersion is unchanged.
	sAfterSet := database.currentLeafDetachStamp()
	if sAfterSet == s1 {
		t.Fatalf("expected SetLeafPageLog to invalidate detach stamp: before=%+v after=%+v", s1, sAfterSet)
	}
	if sAfterSet.leafGenerationStateVersion != s1.leafGenerationStateVersion {
		t.Fatalf("expected LeafGenerationStateVersion unchanged across SetLeafPageLog: before=%d after=%d",
			s1.leafGenerationStateVersion, sAfterSet.leafGenerationStateVersion)
	}

	// No active sealed writer -> must return false without invoking DetachSealedLeafPageLogSegments.
	detached, s2, err := database.detachCompactStorageSealedLeafWritersWithStamp()
	if err != nil {
		t.Fatalf("detachCompactStorageSealedLeafWritersWithStamp (clean): %v", err)
	}
	if detached {
		t.Fatalf("expected detached=false when no active writer is sealed")
	}
	if s2 != sAfterSet {
		t.Fatalf("expected unchanged stamp %+v, got %+v", sAfterSet, s2)
	}
	if got := wrapper.detachCalls.Load(); got != 0 {
		t.Fatalf("expected 0 detach calls when no sealed writer active, got %d", got)
	}

	// Simulate an active lane parked on already-sealed raw1 -> must detach it.
	wrapper.mu.Lock()
	wrapper.extra = []LeafPageLogSegment{{Path: path1, FileID: fileID1}}
	wrapper.mu.Unlock()
	detached, _, err = database.detachCompactStorageSealedLeafWritersWithStamp()
	if err != nil {
		t.Fatalf("detachCompactStorageSealedLeafWritersWithStamp (active sealed): %v", err)
	}
	if !detached {
		t.Fatalf("expected detached=true when active writer pointed at sealed raw1=%d", raw1)
	}
	if got := wrapper.detachCalls.Load(); got != 1 {
		t.Fatalf("expected 1 detach call, got %d", got)
	}
	wrapper.mu.Lock()
	gotLast := wrapper.lastDetachedID
	remaining := len(wrapper.extra)
	wrapper.mu.Unlock()
	if gotLast != raw1 || remaining != 0 {
		t.Fatalf("expected raw1=%d detached and 0 remaining, got last=%d remaining=%d", raw1, gotLast, remaining)
	}

	// Repeating detach after cleanup must not invoke DetachSealedLeafPageLogSegments again.
	detached, _, err = database.detachCompactStorageSealedLeafWritersWithStamp()
	if err != nil {
		t.Fatalf("detachCompactStorageSealedLeafWritersWithStamp (repeat): %v", err)
	}
	if detached || wrapper.detachCalls.Load() != 1 {
		t.Fatalf("expected no-op on repeat detach, detached=%v calls=%d", detached, wrapper.detachCalls.Load())
	}
}

func TestCompactStorage_SkipsRedundantDetachWhenStateVersionUnchanged(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "cs", 1024, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	writeLeafGenerationKeyRange(t, database, "cs", 0, 512, 'b')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	writeLeafGenerationKeyRange(t, database, "cs", 0, 512, 'c')

	wrapper := &countingDetachingLeafLog{LeafPageLog: leafLog}
	database.SetLeafPageLog(wrapper)

	var detachChecks []bool
	database.compactStorageBeforeDetachCheck = func(skipped bool) {
		detachChecks = append(detachChecks, skipped)
	}
	t.Cleanup(func() { database.compactStorageBeforeDetachCheck = nil })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stats, err := database.CompactStorage(ctx, CompactStorageOptions{
		Mode:              CompactStorageDefault,
		LeafPackMaxPasses: 2,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if got := database.LeafGenerationSealedCount(); got != mustCountSealedFromManifest(database) {
		t.Fatalf("LeafGenerationSealedCount=%d, want %d", got, mustCountSealedFromManifest(database))
	}
	t.Logf("detachChecks=%v detachCalls=%d currentCalls=%d sealedCount=%d", detachChecks, wrapper.detachCalls.Load(), wrapper.currentCalls.Load(), database.LeafGenerationSealedCount())
	if rootpublication.StableRelativeNamespaceSupported() {
		// leaf-generation-pack-1 installs a new manifest revision for the rewritten
		// segment, so the post-pack guard must re-check (not falsely skip) and
		// still avoid calling DetachSealedLeafPageLogSegments again.
		if len(detachChecks) == 0 || detachChecks[0] {
			t.Fatalf("expected post-pack detach check to run after pack manifest install, got checks=%v", detachChecks)
		}
	} else {
		// On platforms without stable relative namespace support (Windows),
		// leaf-generation-pack-1 exits as Unsupported before the post-pack
		// detach check; leaf-generation-gc performs the single detach call.
		var sawUnsupportedPack bool
		for _, phase := range stats.Phases {
			if phase.Name == "leaf-generation-pack-1" && phase.Status == CompactStoragePhaseStatusUnsupported {
				sawUnsupportedPack = true
			}
		}
		if !sawUnsupportedPack {
			t.Fatalf("expected leaf-generation-pack-1 to report unsupported on this platform, phases=%+v", stats.Phases)
		}
		if len(detachChecks) != 0 {
			t.Fatalf("expected no post-pack detach check when leaf-generation-pack-1 is unsupported, got checks=%v", detachChecks)
		}
	}
	if got := wrapper.detachCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 detach call (during initial seal), got %d", got)
	}

	// Directly verify shouldSkipCompactStorageDetach returns true when the
	// stamp is unchanged and false when manifestEpoch, leafGenerationStateVersion,
	// or leafPageLogVersion changes.
	_, sealedStamp, err := database.sealCompactStorageCurrentLeafGenerationWithStamp(nil)
	if err != nil {
		t.Fatalf("sealCompactStorageCurrentLeafGenerationWithStamp: %v", err)
	}
	if !database.shouldSkipCompactStorageDetach(sealedStamp) {
		t.Fatalf("expected unchanged stamp %+v to skip detach check", sealedStamp)
	}
	database.mu.Lock()
	database.setLeafGenerationManifestLocked(database.leafGenerationManifest)
	database.mu.Unlock()
	if database.shouldSkipCompactStorageDetach(sealedStamp) {
		t.Fatalf("expected manifest epoch install to invalidate detach stamp %+v", sealedStamp)
	}
	_, sealedStamp, err = database.sealCompactStorageCurrentLeafGenerationWithStamp(nil)
	if err != nil {
		t.Fatalf("sealCompactStorageCurrentLeafGenerationWithStamp (2): %v", err)
	}
	if !database.shouldSkipCompactStorageDetach(sealedStamp) {
		t.Fatalf("expected refreshed stamp %+v to skip detach check", sealedStamp)
	}
	if err := database.publishLeafGenerationState(false); err != nil {
		t.Fatalf("publishLeafGenerationState: %v", err)
	}
	if database.shouldSkipCompactStorageDetach(sealedStamp) {
		t.Fatalf("expected LeafGenerationStateVersion bump to invalidate detach stamp %+v", sealedStamp)
	}
	_, sealedStamp, err = database.sealCompactStorageCurrentLeafGenerationWithStamp(nil)
	if err != nil {
		t.Fatalf("sealCompactStorageCurrentLeafGenerationWithStamp (3): %v", err)
	}
	if !database.shouldSkipCompactStorageDetach(sealedStamp) {
		t.Fatalf("expected refreshed stamp %+v to skip detach check", sealedStamp)
	}
	database.SetLeafPageLog(wrapper)
	if database.shouldSkipCompactStorageDetach(sealedStamp) {
		t.Fatalf("expected SetLeafPageLog leafPageLogVersion bump to invalidate detach stamp %+v", sealedStamp)
	}
}

func TestLeafGenerationGC_ReconcilesAlreadyDetachedWritableFlag(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "rec", 256, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "rec", 256, 'b')
	_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)

	// Simulate an interrupted prior detach: fileID1 is already sealed in the
	// manifest and no longer reported as an active writer, yet valueLogManager
	// still tracks it as current-writable.
	if err := database.valueLogManager.PromoteCurrentWritable(fileID1); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID1): %v", err)
	}
	isWritable := func(target uint32) bool {
		for _, id := range database.valueLogManager.CurrentWritableFileIDs() {
			if id == target {
				return true
			}
		}
		return false
	}
	if !isWritable(fileID1) {
		t.Fatalf("precondition: expected fileID1=%d marked writable", fileID1)
	}

	wrapper := &countingDetachingLeafLog{LeafPageLog: leafLog}
	database.SetLeafPageLog(wrapper)

	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DetachSealedCurrentWriters: true,
	}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if isWritable(fileID1) {
		t.Fatalf("expected stale writable flag on already-detached sealed fileID1=%d to be cleared", fileID1)
	}
	if !isWritable(fileID2) {
		t.Fatalf("expected active writer fileID2=%d to remain marked writable", fileID2)
	}
	if got := wrapper.detachCalls.Load(); got != 0 {
		t.Fatalf("expected 0 detach calls for already-detached fileID1, got %d", got)
	}
}

func TestLeafGenerationGC_DetachesPendingCreatedSealedSegment(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "pend", 256, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	raw1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "pend", 256, 'b')

	// Simulate a rotated sealed segment that is no longer current yet still
	// queued in the cached leaf-page-log owner's pending created-segments queue.
	wrapper := &countingDetachingLeafLog{
		LeafPageLog:  leafLog,
		extraCreated: []LeafPageLogSegment{{Path: path1, FileID: fileID1}},
	}
	database.SetLeafPageLog(wrapper)

	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DetachSealedCurrentWriters: true,
	}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	wrapper.mu.Lock()
	remainingCreated := len(wrapper.extraCreated)
	lastDetached := wrapper.lastDetachedID
	wrapper.mu.Unlock()
	if remainingCreated != 0 || lastDetached != raw1 {
		t.Fatalf("expected pending sealed raw1=%d pruned, got lastDetached=%d remainingCreated=%d", raw1, lastDetached, remainingCreated)
	}
	if got := wrapper.detachCalls.Load(); got != 1 {
		t.Fatalf("expected 1 detach call for pending sealed segment, got %d", got)
	}
}

type detachOnlyLeafLog struct {
	LeafPageLog
	detachCalls atomic.Int64
	lastIDs     map[uint32]struct{}
}

func (l *detachOnlyLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.detachCalls.Add(1)
	l.lastIDs = make(map[uint32]struct{}, len(sealedRawFileIDs))
	for id := range sealedRawFileIDs {
		l.lastIDs[id] = struct{}{}
	}
	return nil
}

func TestLeafGenerationGC_DetachesFallbackWhenLogDoesNotReportSegments(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "fb", 256, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	raw1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "fb", 256, 'b')

	// Wrap a nil-reporting stub so it implements ONLY LeafPageLogSealedSegmentDetacher.
	if err := database.valueLogManager.PromoteCurrentWritable(fileID1); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID1): %v", err)
	}
	isWritable := func(target uint32) bool {
		for _, id := range database.valueLogManager.CurrentWritableFileIDs() {
			if id == target {
				return true
			}
		}
		return false
	}
	var emptyBase LeafPageLog
	detacher := &detachOnlyLeafLog{LeafPageLog: emptyBase}
	database.SetLeafPageLog(detacher)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })

	if detached, err := database.detachCompactStorageSealedLeafWriters(); err != nil {
		t.Fatalf("detachCompactStorageSealedLeafWriters: %v", err)
	} else if detached {
		t.Fatalf("expected detached=false when log cannot report current segments")
	}
	if !isWritable(fileID1) {
		t.Fatalf("expected writable flag on fileID1=%d preserved without complete current-segment snapshot", fileID1)
	}

	detacher.detachCalls.Store(0)
	detacher.lastIDs = nil
	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DetachSealedCurrentWriters: true,
	}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got := detacher.detachCalls.Load(); got != 1 {
		t.Fatalf("expected 1 fallback detach call for detach-only log, got %d", got)
	}
	if _, ok := detacher.lastIDs[raw1]; !ok {
		t.Fatalf("expected sealed raw1=%d passed to detach-only log, got %v", raw1, detacher.lastIDs)
	}
	if !isWritable(fileID1) {
		t.Fatalf("expected GC not to demote fileID1=%d without complete current-segment snapshot", fileID1)
	}
}

type currentOnlyDetachingLeafLog struct {
	LeafPageLog
	current     []LeafPageLogSegment
	detachCalls atomic.Int64
	lastIDs     map[uint32]struct{}
}

func (l *currentOnlyDetachingLeafLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return append([]LeafPageLogSegment(nil), l.current...), nil
}

func (l *currentOnlyDetachingLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.detachCalls.Add(1)
	l.lastIDs = make(map[uint32]struct{}, len(sealedRawFileIDs))
	for id := range sealedRawFileIDs {
		l.lastIDs[id] = struct{}{}
	}
	return nil
}

func TestLeafGenerationGC_FallbackWhenLogReportsCurrentOnly(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "curonly", 256, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	raw1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "curonly", 256, 'b')
	path2, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	raw2 := page.ValueLogSegmentID(fileID2)

	// Reports current segments (only fileID2) but does NOT report created segments.
	// Both CompactStorage detach and LeafGenerationGC must pass all sealed IDs
	// (including raw1) so a pending created entry cannot be skipped, while still
	// demoting stale writable flags based on the complete current inventory.
	if err := database.valueLogManager.PromoteCurrentWritable(fileID1); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID1): %v", err)
	}
	isWritable := func(target uint32) bool {
		for _, id := range database.valueLogManager.CurrentWritableFileIDs() {
			if id == target {
				return true
			}
		}
		return false
	}
	detacher := &currentOnlyDetachingLeafLog{
		current: []LeafPageLogSegment{{Path: path2, FileID: fileID2}},
	}
	database.SetLeafPageLog(detacher)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })

	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DetachSealedCurrentWriters: true,
	}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got := detacher.detachCalls.Load(); got != 1 {
		t.Fatalf("expected 1 fallback detach call for current-only log, got %d", got)
	}
	if _, ok := detacher.lastIDs[raw1]; !ok {
		t.Fatalf("expected sealed raw1=%d passed to current-only log, got %v", raw1, detacher.lastIDs)
	}
	if _, ok := detacher.lastIDs[raw2]; ok {
		t.Fatalf("did not expect writable raw2=%d in detach set %v", raw2, detacher.lastIDs)
	}
	if isWritable(fileID1) {
		t.Fatalf("expected stale writable flag on raw1=%d demoted using complete current inventory", raw1)
	}
	if !isWritable(fileID2) {
		t.Fatalf("expected active raw2=%d to remain writable", raw2)
	}
}

type failingCreatedDetachingLeafLog struct {
	LeafPageLog
	current     []LeafPageLogSegment
	detachCalls atomic.Int64
	lastIDs     map[uint32]struct{}
}

func (l *failingCreatedDetachingLeafLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return append([]LeafPageLogSegment(nil), l.current...), nil
}

func (l *failingCreatedDetachingLeafLog) CreatedLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return nil, errors.New("created inventory unavailable")
}

func (l *failingCreatedDetachingLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.detachCalls.Add(1)
	l.lastIDs = make(map[uint32]struct{}, len(sealedRawFileIDs))
	for id := range sealedRawFileIDs {
		l.lastIDs[id] = struct{}{}
	}
	return nil
}

func TestLeafGenerationGC_FallbackWhenCreatedSnapshotFails(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "failcreated", 256, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	raw1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "failcreated", 256, 'b')
	path2, fileID2 := currentLeafSegmentOrFatal(t, leafLog)

	if err := database.valueLogManager.PromoteCurrentWritable(fileID1); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID1): %v", err)
	}
	isWritable := func(target uint32) bool {
		for _, id := range database.valueLogManager.CurrentWritableFileIDs() {
			if id == target {
				return true
			}
		}
		return false
	}
	detacher := &failingCreatedDetachingLeafLog{
		current: []LeafPageLogSegment{{Path: path2, FileID: fileID2}},
	}
	database.SetLeafPageLog(detacher)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })

	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DetachSealedCurrentWriters: true,
	}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got := detacher.detachCalls.Load(); got != 1 {
		t.Fatalf("expected 1 fallback detach call when created snapshot fails, got %d", got)
	}
	if _, ok := detacher.lastIDs[raw1]; !ok {
		t.Fatalf("expected sealed raw1=%d passed to detacher on created snapshot error, got %v", raw1, detacher.lastIDs)
	}
	if isWritable(fileID1) {
		t.Fatalf("expected stale writable flag on raw1=%d demoted after refreshed current inventory", raw1)
	}
	if !isWritable(fileID2) {
		t.Fatalf("expected active raw2=%d to remain writable", fileID2)
	}
}

type singleSegmentLegacyLeafLog struct {
	LeafPageLog
	path        string
	fileID      uint32
	detached    bool
	detachCalls atomic.Int64
}

func (l *singleSegmentLegacyLeafLog) CurrentValueLogSegment() (string, uint32, bool) {
	if l.detached || l.fileID == 0 {
		return "", 0, false
	}
	return l.path, l.fileID, true
}

func (l *singleSegmentLegacyLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.detachCalls.Add(1)
	if rawID, ok := rawLeafGenerationFileID(l.fileID); ok {
		if _, targeted := sealedRawFileIDs[rawID]; targeted {
			l.detached = true
		}
	}
	return nil
}

func TestLeafPageLogReportsCurrentSegments_RejectsLegacySingleSegment(t *testing.T) {
	legacy := &singleSegmentLegacyLeafLog{path: "legacy.log", fileID: 42}
	if leafPageLogReportsCurrentSegments(legacy) {
		t.Fatalf("expected legacy single-segment reporter not to qualify as complete current inventory")
	}
	if _, canFilter := leafPageLogCanFilterSealedDetach(legacy); canFilter {
		t.Fatalf("expected legacy single-segment reporter not to allow filtered detach")
	}

	// Verify that when a legacy single-segment reporter explicitly drops its
	// previously-observed sealed writer on detach, that observed writer is
	// demoted while an unreported sealed writer remains marked writable.
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "leg", 256, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	writeLeafGenerationKeys(t, database, "leg", 256, 'b')
	_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	writeLeafGenerationKeys(t, database, "leg", 256, 'c')

	if err := database.valueLogManager.PromoteCurrentWritable(fileID1); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID1): %v", err)
	}
	if err := database.valueLogManager.PromoteCurrentWritable(fileID2); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID2): %v", err)
	}
	isWritable := func(target uint32) bool {
		for _, id := range database.valueLogManager.CurrentWritableFileIDs() {
			if id == target {
				return true
			}
		}
		return false
	}
	obsLegacy := &singleSegmentLegacyLeafLog{path: path1, fileID: fileID1}
	database.SetLeafPageLog(obsLegacy)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })

	detached, err := database.detachCompactStorageSealedLeafWriters()
	if err != nil {
		t.Fatalf("detachCompactStorageSealedLeafWriters: %v", err)
	}
	if !detached {
		t.Fatalf("expected detached=true when observed legacy writer disappeared")
	}
	if isWritable(fileID1) {
		t.Fatalf("expected observed disappeared legacy writer fileID1=%d demoted", fileID1)
	}
	if !isWritable(fileID2) {
		t.Fatalf("expected unreported sealed fileID2=%d NOT to be demoted by legacy reporter", fileID2)
	}
}

type failOnceCurrentDetachingLeafLog struct {
	LeafPageLog
	current     []LeafPageLogSegment
	calls       atomic.Int64
	detachCalls atomic.Int64
	lastIDs     map[uint32]struct{}
}

func (l *failOnceCurrentDetachingLeafLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	if l.calls.Add(1) == 1 {
		return nil, errors.New("transient current inventory error")
	}
	return append([]LeafPageLogSegment(nil), l.current...), nil
}

func (l *failOnceCurrentDetachingLeafLog) CreatedLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return nil, nil
}

func (l *failOnceCurrentDetachingLeafLog) DetachSealedLeafPageLogSegments(sealedRawFileIDs map[uint32]struct{}) error {
	l.detachCalls.Add(1)
	l.lastIDs = make(map[uint32]struct{}, len(sealedRawFileIDs))
	for id := range sealedRawFileIDs {
		l.lastIDs[id] = struct{}{}
	}
	return nil
}

func TestLeafGenerationGC_FallbackWhenPreDetachCurrentSnapshotFails(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "failcur", 256, 'a')
	_, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	raw1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, database, "failcur", 256, 'b')
	path2, fileID2 := currentLeafSegmentOrFatal(t, leafLog)

	if err := database.valueLogManager.PromoteCurrentWritable(fileID1); err != nil {
		t.Fatalf("PromoteCurrentWritable(fileID1): %v", err)
	}
	isWritable := func(target uint32) bool {
		for _, id := range database.valueLogManager.CurrentWritableFileIDs() {
			if id == target {
				return true
			}
		}
		return false
	}
	detacher := &failOnceCurrentDetachingLeafLog{
		current: []LeafPageLogSegment{{Path: path2, FileID: fileID2}},
	}
	database.SetLeafPageLog(detacher)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })

	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DetachSealedCurrentWriters: true,
	}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got := detacher.detachCalls.Load(); got != 1 {
		t.Fatalf("expected 1 fallback detach call when pre-detach current snapshot fails, got %d", got)
	}
	if _, ok := detacher.lastIDs[raw1]; !ok {
		t.Fatalf("expected sealed raw1=%d passed to detacher on transient snapshot error, got %v", raw1, detacher.lastIDs)
	}
	if isWritable(fileID1) {
		t.Fatalf("expected stale writable flag on raw1=%d demoted after fresh post-detach snapshot", raw1)
	}
	if !isWritable(fileID2) {
		t.Fatalf("expected active raw2=%d to remain writable", fileID2)
	}
}

func mustCountSealedFromManifest(database *DB) int {
	database.mu.RLock()
	defer database.mu.RUnlock()
	sealed, _ := countLeafGenerationStatesForCounters(database.leafGenerationManifest)
	return int(sealed)
}
