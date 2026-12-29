package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/rootpublication"
)

func commandWALFileSyncCalls(t *testing.T, d *DB) uint64 {
	t.Helper()
	raw := d.Stats()["treedb.command_wal.file_sync.calls_total"]
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse treedb.command_wal.file_sync.calls_total=%q: %v", raw, err)
	}
	return n
}

func relaxedRotatedCommandWALTestValue(fill byte, keyIdx int) []byte {
	// Generate deterministic incompressible bytes so each 16-key batch exceeds
	// the 64 KiB WAL rotation threshold even with RawKVBatch WAL compression.
	val := make([]byte, 1024)
	state := (uint64(fill) << 56) ^ (uint64(keyIdx+1) * 0x9e3779b97f4a7c15) ^ 0x243f6a8885a308d3
	for off := 0; off < len(val); off += 8 {
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		binary.LittleEndian.PutUint64(val[off:off+8], z^(z>>31))
	}
	return val
}

func seedRelaxedRotatedCommandWAL(t *testing.T, d *DB, numBatches, keysPerBatch int, fill byte) {
	t.Helper()
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		b := d.NewBatch()
		for i := 0; i < keysPerBatch; i++ {
			idx := batchIdx*keysPerBatch + i
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(idx))
			if err := b.Set(k[:], relaxedRotatedCommandWALTestValue(fill, idx)); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write batch %d: %v", batchIdx, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch %d: %v", batchIdx, err)
		}
	}
}

func TestCloseCommandWALCheckpointPrefixSkipsCoveredRotationSyncs(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if d != nil {
			_ = d.Close()
		}
	}()

	const numBatches = 16
	const keysPerBatch = 16
	seedRelaxedRotatedCommandWAL(t, d, numBatches, keysPerBatch, 'r')

	// Verify multiple rotated WAL segments accumulated in dependency debt before Checkpoint.
	if !d.commandWALDebt.hasPhysicalDependenciesThrough(d.CommandWALNextLSN() - 1) {
		t.Fatalf("expected rotated WAL segments in commandWALDebt before Checkpoint")
	}

	// Converge both recoverable durable root slots so durableRootAppliedCommandLSN
	// covers the rotated segments before testing immediate-cleanup sync skipping.
	if got := waitForDurableRootThroughVisible7055(t, d); got < d.CommandWALNextLSN()-1 {
		t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, d.CommandWALNextLSN()-1)
	}

	// Count closed rotated segments before Checkpoint so we can verify that
	// earlier superseded segments skip fsync while the final same-lane recovery
	// anchor segment is still synced.
	activeBefore, _ := d.commandWALActiveSegmentSnapshot()
	segsBefore, err := listWALSegments(d.dir)
	if err != nil {
		t.Fatalf("listWALSegments: %v", err)
	}
	rotatedBefore := 0
	for _, seg := range segsBefore {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && !samePath(seg.path, activeBefore) {
			rotatedBefore++
		}
	}
	if rotatedBefore < 2 {
		t.Fatalf("expected >= 2 rotated WAL segments before Checkpoint, got %d", rotatedBefore)
	}

	syncsBefore := commandWALFileSyncCalls(t, d)
	var syncedRotated atomic.Int64
	d.commandWALDebt.testObserveRotationFileSync = func(*rootpublication.StableResourceToken) {
		syncedRotated.Add(1)
	}
	if err := d.CheckpointAndConvergeCommandWAL(); err != nil {
		t.Fatalf("CheckpointAndConvergeCommandWAL: %v", err)
	}
	syncsAfter := commandWALFileSyncCalls(t, d)
	if commandWALDeletionBarrierSupportedFn() {
		if delta := syncsAfter - syncsBefore; delta != 1 {
			t.Fatalf("expected covered relaxed CheckpointAndConvergeCommandWAL to skip N-1 superseded rotation syncs and keep exactly 1 durable anchor sync (rotatedBefore=%d): before=%d after=%d delta=%d", rotatedBefore, syncsBefore, syncsAfter, delta)
		}
		if got := syncedRotated.Load(); got > 1 || got >= int64(rotatedBefore) {
			t.Fatalf("expected at most 1 durable anchor rotated segment synced when deletion barrier is supported (rotatedBefore=%d), got %d", rotatedBefore, got)
		}
	} else {
		if got := syncedRotated.Load(); got < int64(rotatedBefore) {
			t.Fatalf("expected platform without deletion dir-sync barrier to sync all %d rotated segments, got %d", rotatedBefore, got)
		}
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()
	for idx := 0; idx < numBatches*keysPerBatch; idx++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(idx))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("Get(%d): %v", idx, err)
		}
		if !bytes.Equal(got, relaxedRotatedCommandWALTestValue('r', idx)) {
			t.Fatalf("Get(%d) mismatch", idx)
		}
	}
}

func TestCloseCommandWALCheckpointPrefixWithoutDeletionBarrierPreservesRotationSyncs(t *testing.T) {
	origSupported := commandWALDeletionBarrierSupportedFn
	commandWALDeletionBarrierSupportedFn = func() bool { return false }
	defer func() { commandWALDeletionBarrierSupportedFn = origSupported }()

	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	seedRelaxedRotatedCommandWAL(t, d, 16, 16, 'w')
	if got := waitForDurableRootThroughVisible7055(t, d); got < d.CommandWALNextLSN()-1 {
		t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, d.CommandWALNextLSN()-1)
	}

	activeBefore, _ := d.commandWALActiveSegmentSnapshot()
	segsBefore, err := listWALSegments(d.dir)
	if err != nil {
		t.Fatalf("listWALSegments: %v", err)
	}
	rotatedBefore := 0
	for _, seg := range segsBefore {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && !samePath(seg.path, activeBefore) {
			rotatedBefore++
		}
	}
	if rotatedBefore < 2 {
		t.Fatalf("expected >= 2 rotated WAL segments before Checkpoint, got %d", rotatedBefore)
	}

	var syncedRotated atomic.Int64
	d.commandWALDebt.testObserveRotationFileSync = func(*rootpublication.StableResourceToken) {
		syncedRotated.Add(1)
	}
	if err := d.CheckpointAndConvergeCommandWAL(); err != nil {
		t.Fatalf("CheckpointAndConvergeCommandWAL: %v", err)
	}
	if got := syncedRotated.Load(); got < int64(rotatedBefore) {
		t.Fatalf("without deletion barrier, expected all %d rotated segments synced via rotation debt barrier, got %d", rotatedBefore, got)
	}
}

func TestCheckpointWithoutCommandWALCleanupPreservesRotationSyncs(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	seedRelaxedRotatedCommandWAL(t, d, 12, 16, 'p')
	if !d.commandWALDebt.hasPhysicalDependenciesThrough(d.CommandWALNextLSN() - 1) {
		t.Fatalf("expected rotated WAL segments in commandWALDebt before CheckpointWithoutCommandWALCleanup")
	}

	// Direct CheckpointWithoutCommandWALCleanup (used by ExportPITRBackup) leaves
	// closed segments on disk and must preserve full rotation sync barriers.
	if err := d.CheckpointWithoutCommandWALCleanup(); err != nil {
		t.Fatalf("CheckpointWithoutCommandWALCleanup: %v", err)
	}
	if d.commandWALDebt.hasPhysicalDependenciesThrough(d.CommandWALNextLSN() - 1) {
		t.Fatalf("expected commandWALDebt to be synced and released by CheckpointWithoutCommandWALCleanup")
	}
}

func TestCloseCommandWALCheckpointPrefixStillSyncsUnderDurabilityCut(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	seedRelaxedRotatedCommandWAL(t, d, 12, 16, 'c')

	// The ahead writer can also emit sync events while the hook is installed.
	// Only a sync of a previously rotated segment proves the prefix barrier.
	active, _ := d.commandWALActiveSegmentSnapshot()
	segments, err := listWALSegments(d.dir)
	if err != nil {
		t.Fatal(err)
	}
	rotated := make(map[string]bool)
	for _, seg := range segments {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && !samePath(seg.path, active) {
			rotated[seg.path] = true
		}
	}
	var synced atomic.Bool
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Resource == durabilitycut.ResourceCommandWAL && event.Point == durabilitycut.BeforeDependencyFileSync && rotated[event.Path] {
			synced.Store(true)
		}
		return nil
	})
	defer restore()

	unlock := d.lockCommandWALRawPublish()
	_, _, err = d.closeCommandWALCheckpointPrefixWithDurableApplied(commitlog.SealedRotationDebt{}, d.CommandWALNextLSN()-1, true)
	unlock()
	if err != nil {
		t.Fatalf("closeCommandWALCheckpointPrefixWithDurableApplied: %v", err)
	}
	if !synced.Load() {
		t.Fatalf("expected durabilitycut mode to preserve rotated WAL dependency file syncs, got 0")
	}
}

func TestCloseCommandWALCheckpointPrefixPreservesDurableAnchorWhenCleanupDeclines(t *testing.T) {
	if !commandWALDeletionBarrierSupportedFn() {
		t.Skip("platform does not support deletion directory sync barriers; relaxed checkpoints preserve all rotation syncs")
	}
	const (
		envChildFlag = "TREEDB_TEST_CRASH_IMMEDIATE_CHECKPOINT_CHILD"
		envChildDir  = "TREEDB_TEST_CRASH_IMMEDIATE_CHECKPOINT_DIR"
		numBatches   = 16
		keysPerBatch = 16
	)

	makeOpts := func(dir string) Options {
		return Options{
			Dir:                             dir,
			Durability:                      DurabilityWALOnRelaxed,
			CommandWAL:                      true,
			WALMaxSegmentBytes:              64 << 10,
			FreshRelaxedStandaloneWALStream: true,
			IndexOuterLeavesInValueLog:      true,
			DisableBackgroundPrune:          true,
			ValueLog: ValueLogOptions{
				PointerThreshold: 1 << 20,
			},
		}
	}

	if os.Getenv(envChildFlag) == "1" {
		dir := os.Getenv(envChildDir)
		d, err := Open(makeOpts(dir))
		if err != nil {
			t.Fatalf("child Open: %v", err)
		}
		seedRelaxedRotatedCommandWAL(t, d, numBatches, keysPerBatch, 'a')
		// Converge both durable root slots so durableRootAppliedCommandLSN covers
		// the earlier rotated segments, letting CheckpointForImmediateCommandWALCleanup
		// skip syncing earlier covered segments while syncing the final anchor.
		frontier := d.CommandWALNextLSN() - 1
		if got := waitForDurableRootThroughVisible7055(t, d); got < frontier {
			t.Fatalf("child durableRootAppliedCommandLSN=%d want >= %d", got, frontier)
		}

		tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
		if err != nil {
			t.Fatalf("child rotationFileViewThrough: %v", err)
		}
		if len(tokens) < 2 {
			t.Fatalf("child expected >= 2 rotated WAL tokens before checkpoint, got %d", len(tokens))
		}
		// rotationFileViewThrough returns rotated segments in rotation order:
		// the final token is the per-lane recovery anchor and earlier tokens are
		// superseded covered segments.
		anchorToken := tokens[len(tokens)-1]
		earlierTokens := tokens[:len(tokens)-1]

		synced := make(map[string]int, len(tokens))
		d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
			synced[tok.ResourceID()]++
		}
		if err := d.CheckpointForImmediateCommandWALCleanup(); err != nil {
			t.Fatalf("child CheckpointForImmediateCommandWALCleanup: %v", err)
		}
		if synced[anchorToken.ResourceID()] == 0 {
			t.Fatalf("child expected CheckpointForImmediateCommandWALCleanup to sync recovery anchor %s", anchorToken.ResourceID())
		}
		skippedEarlier := 0
		var skippedPath string
		for _, tok := range earlierTokens {
			if synced[tok.ResourceID()] == 0 {
				skippedEarlier++
				if skippedPath == "" {
					skippedPath = tok.DiagnosticPath()
				}
			}
		}
		if skippedEarlier == 0 || skippedPath == "" {
			t.Fatalf("child expected CheckpointForImmediateCommandWALCleanup to skip syncing at least one earlier covered segment (earlier=%d, skippedPath=%q)", len(earlierTokens), skippedPath)
		}
		fmt.Printf("SKIPPED_SEG=%s\nANCHOR_SEG=%s\n", skippedPath, anchorToken.DiagnosticPath())
		// Exit immediately WITHOUT calling d.Close() so Close cannot run
		// covered-segment cleanup before the parent inspects the WAL namespace
		// and reopens from the crashed post-checkpoint state.
		os.Exit(0)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCloseCommandWALCheckpointPrefixPreservesDurableAnchorWhenCleanupDeclines$")
	cmd.Env = append(os.Environ(), envChildFlag+"=1", envChildDir+"="+dir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("crash-exit child failed: %v\n%s", err, string(out))
	}
	var skippedPath, anchorPath string
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if p, ok := strings.CutPrefix(line, "SKIPPED_SEG="); ok {
			skippedPath = p
		} else if p, ok := strings.CutPrefix(line, "ANCHOR_SEG="); ok {
			anchorPath = p
		}
	}
	if skippedPath == "" || anchorPath == "" || skippedPath == anchorPath {
		t.Fatalf("expected distinct SKIPPED_SEG and ANCHOR_SEG from child, got skipped=%q anchor=%q\n%s", skippedPath, anchorPath, string(out))
	}

	// Verify covered rotated WAL segments and the reported recovery anchor
	// remain on disk (Close did not clean them).
	segs, err := listWALSegments(dir)
	if err != nil {
		t.Fatalf("listWALSegments(%s): %v", dir, err)
	}
	cmdSegs := 0
	var skippedSeg, anchorSeg logSegment
	var hasSkippedSeg, hasAnchorSeg bool
	skippedBase := filepath.Base(skippedPath)
	anchorBase := filepath.Base(anchorPath)
	for _, seg := range segs {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && strings.HasPrefix(filepath.Base(seg.path), "commit-") {
			cmdSegs++
			switch filepath.Base(seg.path) {
			case skippedBase:
				skippedSeg = seg
				hasSkippedSeg = true
			case anchorBase:
				anchorSeg = seg
				hasAnchorSeg = true
			}
		}
	}
	if cmdSegs < 3 {
		t.Fatalf("expected >= 3 command WAL segments retained on disk after crash-exit before cleanup, got %d", cmdSegs)
	}
	if !hasSkippedSeg {
		t.Fatalf("reported skipped segment %q (base %q) not found in retained WAL segments", skippedPath, skippedBase)
	}
	if !hasAnchorSeg {
		t.Fatalf("reported recovery anchor %q (base %q) not found in retained WAL segments", anchorPath, anchorBase)
	}
	if anchorSeg.lane != skippedSeg.lane || anchorSeg.seq <= skippedSeg.seq {
		t.Fatalf("expected recovery anchor (%s lane=%d seq=%d) after skipped segment (%s lane=%d seq=%d) on same lane",
			anchorBase, anchorSeg.lane, anchorSeg.seq, skippedBase, skippedSeg.lane, skippedSeg.seq)
	}

	// Remove any other later same-lane segments so anchorSeg is the sole later
	// same-lane segment capable of proving coverage for skippedSeg during recovery.
	for _, seg := range segs {
		if seg.valueLog || !isCommandWALLaneSegment(seg) || seg.lane != skippedSeg.lane {
			continue
		}
		if seg.seq > skippedSeg.seq && filepath.Base(seg.path) != anchorBase {
			if err := os.Remove(seg.path); err != nil {
				t.Fatalf("Remove extra later same-lane segment %s: %v", seg.path, err)
			}
		}
	}

	// Damage the final occupied frame of the unsynced earlier segment without
	// altering a fixed WAL container's physical size/capacity, so recovery must
	// inspect the torn frame and rely on the synced recovery anchor.
	damageOccupiedFrame := func(segPath string) {
		f, err := os.OpenFile(segPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(%s): %v", segPath, err)
		}
		defer f.Close()
		logicalSize, err := commitlog.LogicalFileSize(f)
		if err != nil {
			t.Fatalf("LogicalFileSize(%s): %v", segPath, err)
		}
		fixed, err := commitlog.HasFixedWALMagic(f)
		if err != nil {
			t.Fatalf("HasFixedWALMagic(%s): %v", segPath, err)
		}
		if logicalSize <= 32 {
			t.Fatalf("skipped segment %s logicalSize=%d too small to damage last occupied frame", segPath, logicalSize)
		}
		off := logicalSize - 16
		if fixed {
			off += 4096
		}
		var buf [8]byte
		if _, err := f.ReadAt(buf[:], off); err != nil {
			t.Fatalf("ReadAt(%s@%d): %v", segPath, off, err)
		}
		for i := range buf {
			buf[i] ^= 0xff
		}
		if _, err := f.WriteAt(buf[:], off); err != nil {
			t.Fatalf("WriteAt(%s@%d): %v", segPath, off, err)
		}
	}
	damageOccupiedFrame(skippedSeg.path)

	// Negative control: without the synced recovery anchor, recovery must
	// reject the torn skipped segment.
	negDir := t.TempDir()
	copyDirExceptLockForTest(t, dir, negDir)
	relAnchor, err := filepath.Rel(dir, anchorSeg.path)
	if err != nil {
		t.Fatalf("Rel(%s, %s): %v", dir, anchorSeg.path, err)
	}
	if err := os.Remove(filepath.Join(negDir, relAnchor)); err != nil {
		t.Fatalf("Remove anchor in negative control dir: %v", err)
	}
	if negDB, negErr := Open(makeOpts(negDir)); negErr == nil {
		_ = negDB.Close()
		t.Fatalf("expected Open to reject torn skipped segment %s when recovery anchor %s is removed", skippedBase, anchorBase)
	}

	reopened, err := Open(makeOpts(dir))
	if err != nil {
		t.Fatalf("Reopen after immediate-cleanup checkpoint crash with retained covered segments: %v", err)
	}
	defer reopened.Close()
	for idx := 0; idx < numBatches*keysPerBatch; idx++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(idx))
		got, err := reopened.Get(k[:])
		if err != nil {
			t.Fatalf("Get(%d): %v", idx, err)
		}
		if !bytes.Equal(got, relaxedRotatedCommandWALTestValue('a', idx)) {
			t.Fatalf("Get(%d) mismatch", idx)
		}
	}
}

func TestCheckpointForImmediateCommandWALCleanupBoundsSkipByOlderRecoverableRoot(t *testing.T) {
	dir := t.TempDir()
	// Use fake root-publication clock so background timers cannot advance the
	// older recoverable root slot while we seed multiple rotated WAL frames.
	d, _ := openRelaxedCommandWAL7055DB(t, dir)
	defer d.Close()

	// Seed an initial prefix and converge BOTH recoverable root slots to olderApplied.
	seedRelaxedCommandWALRange7055(t, d, 0, 4, 16, 'a')
	olderApplied := waitForDurableRootThroughVisible7055(t, d)
	if olderApplied == 0 {
		t.Fatalf("expected non-zero initial converged durableRootAppliedCommandLSN")
	}

	// Seed 12 additional WAL frames across multiple rotated 64 KiB segments
	// without advancing durable root slots. All frames are visible in d.state
	// (visibleAppliedLSN >= frontier), while the older recoverable root slot
	// remains behind at olderApplied.
	seedRelaxedCommandWALRange7055(t, d, 4, 12, 16, 'u')
	frontier := d.CommandWALNextLSN() - 1
	visibleApplied := d.state.Load().AppliedCommandLSN
	if frontier <= olderApplied+1 {
		t.Fatalf("expected multiple frames beyond olderApplied=%d, got frontier=%d", olderApplied, frontier)
	}
	unboundedSkipMax := visibleApplied
	if frontier-1 < unboundedSkipMax {
		unboundedSkipMax = frontier - 1
	}

	tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
	if err != nil {
		t.Fatalf("rotationFileViewThrough: %v", err)
	}
	var protected []*rootpublication.StableResourceToken
	for _, tok := range tokens {
		maxLSN := tok.Frontier().MaxLSN
		if maxLSN > olderApplied && maxLSN <= unboundedSkipMax {
			protected = append(protected, tok)
		}
	}
	if len(protected) == 0 {
		t.Fatalf("expected >= 1 closed rotated WAL token with olderApplied(%d) < MaxLSN <= min(visible=%d, frontier-1=%d); total tokens=%d",
			olderApplied, visibleApplied, frontier-1, len(tokens))
	}

	synced := make(map[string]int, len(tokens))
	d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
		synced[tok.ResourceID()]++
	}
	defer func() { d.commandWALDebt.testObserveRotationFileSync = nil }()

	// CheckpointForImmediateCommandWALCleanup publishes only one durable root
	// slot (leaving the older recoverable slot at olderApplied). Without the
	// fallback-root cap, protected tokens (MaxLSN <= min(visible, frontier-1))
	// would be skipped; with the cap, every protected token MUST be synced.
	if err := d.CheckpointForImmediateCommandWALCleanup(); err != nil {
		t.Fatalf("CheckpointForImmediateCommandWALCleanup: %v", err)
	}
	if got := d.durableRootAppliedCommandLSN(); got != olderApplied {
		t.Fatalf("expected older recoverable root slot still at %d after single checkpoint, got %d", olderApplied, got)
	}
	for _, tok := range protected {
		if synced[tok.ResourceID()] == 0 {
			t.Fatalf("protected rotated WAL token %s (MaxLSN=%d > olderApplied=%d, <= %d) skipped sync",
				tok.ResourceID(), tok.Frontier().MaxLSN, olderApplied, unboundedSkipMax)
		}
	}
}

func TestCommandWALCleanupWave2AnchorUnlinkFailureAfterSyncedWave1NotRecoveryRequired(t *testing.T) {
	dir := t.TempDir()
	d, _ := openRelaxedCommandWAL7055DB(t, dir)
	defer d.Close()

	// Seed enough frames to produce multiple rotated covered segments plus a
	// per-lane recovery anchor, then converge both durable root slots.
	seedRelaxedCommandWALRange7055(t, d, 0, 12, 16, 'w')
	frontier := d.CommandWALNextLSN() - 1
	if got := waitForDurableRootThroughVisible7055(t, d); got < frontier {
		t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, frontier)
	}
	if pending, err := d.PrepareCommandWALCoveredPrefixCleanup(); err != nil || !pending {
		t.Fatalf("PrepareCommandWALCoveredPrefixCleanup pending=%v err=%v", pending, err)
	}

	segs, err := listWALSegments(dir)
	if err != nil {
		t.Fatalf("listWALSegments: %v", err)
	}
	var maxSeq uint64
	var anchorBase string
	var cmdCount int
	for _, seg := range segs {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && strings.HasPrefix(filepath.Base(seg.path), "commit-") {
			cmdCount++
			if seg.seq > maxSeq {
				maxSeq = seg.seq
				anchorBase = filepath.Base(seg.path)
			}
		}
	}
	if cmdCount < 3 || anchorBase == "" {
		t.Fatalf("expected >= 3 command WAL segments, got %d (anchorBase=%q)", cmdCount, anchorBase)
	}
	// Find the highest non-empty closed segment (the Wave 2 anchor). The active
	// rotated segment is empty (highest seq), so target the second-highest seq.
	var secondSeq uint64
	var wave2AnchorBase string
	for _, seg := range segs {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && strings.HasPrefix(filepath.Base(seg.path), "commit-") {
			if seg.seq < maxSeq && seg.seq > secondSeq {
				secondSeq = seg.seq
				wave2AnchorBase = filepath.Base(seg.path)
			}
		}
	}
	if wave2AnchorBase == "" {
		t.Fatalf("failed to identify Wave 2 anchor segment")
	}

	// Inject a non-mutating unlink error ONLY on the Wave 2 anchor segment so
	// Wave 1 deletions succeed and cross the inter-wave directory sync barrier,
	// while Wave 2 fails without mutating the namespace.
	injectedErr := fmt.Errorf("simulated transient anchor unlink failure")
	origRemove := commandWALSegmentRemoveFn
	var removedWave1 atomic.Int32
	commandWALSegmentRemoveFn = func(path string) error {
		if filepath.Base(path) == wave2AnchorBase {
			return injectedErr
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		removedWave1.Add(1)
		return nil
	}
	defer func() {
		commandWALSegmentRemoveFn = origRemove
	}()

	_, cleanErr := d.CleanupCommandWALCoveredPrefix()
	if cleanErr == nil || !strings.Contains(cleanErr.Error(), injectedErr.Error()) {
		t.Fatalf("CleanupCommandWALCoveredPrefix err = %v, want %v", cleanErr, injectedErr)
	}
	if removedWave1.Load() == 0 {
		t.Fatalf("expected Wave 1 to unlink at least one earlier covered segment before Wave 2 failed")
	}
	if strings.Contains(cleanErr.Error(), ErrRecoveryRequired.Error()) {
		t.Fatalf("Wave 2 non-mutating anchor unlink failure after synced Wave 1 escalated to ErrRecoveryRequired: %v", cleanErr)
	}
	if d.commandWALCleanupNamespaceDirty.Load() {
		t.Fatalf("commandWALCleanupNamespaceDirty should remain false when all Wave 1 deletions crossed the inter-wave barrier and Wave 2 made no mutation")
	}
}
