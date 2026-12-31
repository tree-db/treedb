package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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

		if d.CommandWALActiveBytes() == 0 {
			t.Fatalf("child expected non-empty active WAL segment containing frontier=%d to act as recovery anchor", frontier)
		}
		preSegs, err := listWALSegments(dir)
		if err != nil {
			t.Fatalf("child listWALSegments: %v", err)
		}
		var activeSegPath string
		var activeSegSeq uint64
		for _, seg := range preSegs {
			if !seg.valueLog && isCommandWALLaneSegment(seg) && strings.HasPrefix(filepath.Base(seg.path), "commit-") {
				if seg.seq >= activeSegSeq {
					activeSegSeq = seg.seq
					activeSegPath = seg.path
				}
			}
		}
		if activeSegPath == "" {
			t.Fatalf("child failed to locate active command WAL segment before checkpoint")
		}

		tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
		if err != nil {
			t.Fatalf("child rotationFileViewThrough: %v", err)
		}
		var closedTokens []*rootpublication.StableResourceToken
		for _, tok := range tokens {
			if isCoveredRotatedWALToken(tok, frontier-1) {
				closedTokens = append(closedTokens, tok)
			}
		}
		if len(closedTokens) == 0 {
			t.Fatalf("child expected >= 1 covered closed rotated WAL token before checkpoint, got 0 (total=%d)", len(tokens))
		}

		synced := make(map[string]int, len(tokens))
		d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
			synced[tok.ResourceID()]++
		}
		syncsBefore := commandWALFileSyncCalls(t, d)
		if err := d.CheckpointForImmediateCommandWALCleanup(); err != nil {
			t.Fatalf("child CheckpointForImmediateCommandWALCleanup: %v", err)
		}
		// The active segment containing frontier must be synced via the
		// active-rotation path (RotateCommandWALActiveSegment(true)) to serve as
		// the durable upper-bound recovery anchor.
		if syncsAfter := commandWALFileSyncCalls(t, d); syncsAfter <= syncsBefore {
			t.Fatalf("child expected active-rotation anchor sync for %s: before=%d after=%d", filepath.Base(activeSegPath), syncsBefore, syncsAfter)
		}
		skippedEarlier := 0
		var skippedPath string
		for _, tok := range closedTokens {
			if synced[tok.ResourceID()] == 0 {
				skippedEarlier++
				if skippedPath == "" {
					skippedPath = tok.DiagnosticPath()
				}
			}
		}
		if skippedEarlier == 0 || skippedPath == "" {
			t.Fatalf("child expected CheckpointForImmediateCommandWALCleanup to skip syncing at least one earlier covered segment (closed=%d, skippedPath=%q)", len(closedTokens), skippedPath)
		}
		fmt.Printf("SKIPPED_SEG=%s\nANCHOR_SEG=%s\n", skippedPath, activeSegPath)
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

	// Negative control: run a fresh crash-exit child into negDir (preserving
	// valid physical dependency inodes), damage its skipped segment, and remove
	// its synced recovery anchor — recovery must fail with WAL corruption.
	negDir := t.TempDir()
	negCmd := exec.Command(os.Args[0], "-test.run=^TestCloseCommandWALCheckpointPrefixPreservesDurableAnchorWhenCleanupDeclines$")
	negCmd.Env = append(os.Environ(), envChildFlag+"=1", envChildDir+"="+negDir)
	negOut, negCmdErr := negCmd.CombinedOutput()
	if negCmdErr != nil {
		t.Fatalf("negative-control crash-exit child failed: %v\n%s", negCmdErr, string(negOut))
	}
	var negSkippedPath, negAnchorPath string
	for _, line := range strings.Split(string(negOut), "\n") {
		line = strings.TrimSpace(line)
		if p, ok := strings.CutPrefix(line, "SKIPPED_SEG="); ok {
			negSkippedPath = p
		} else if p, ok := strings.CutPrefix(line, "ANCHOR_SEG="); ok {
			negAnchorPath = p
		}
	}
	negSegs, err := listWALSegments(negDir)
	if err != nil {
		t.Fatalf("listWALSegments(%s): %v", negDir, err)
	}
	negSkippedBase := filepath.Base(negSkippedPath)
	negAnchorBase := filepath.Base(negAnchorPath)
	var negSkippedSeg logSegment
	var hasNegSkipped bool
	for _, seg := range negSegs {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && filepath.Base(seg.path) == negSkippedBase {
			negSkippedSeg = seg
			hasNegSkipped = true
		}
	}
	if !hasNegSkipped {
		t.Fatalf("negative-control skipped segment %q not found", negSkippedBase)
	}
	for _, seg := range negSegs {
		if seg.valueLog || !isCommandWALLaneSegment(seg) || seg.lane != negSkippedSeg.lane {
			continue
		}
		if seg.seq > negSkippedSeg.seq {
			if err := os.Remove(seg.path); err != nil {
				t.Fatalf("Remove later segment %s in negative control: %v", seg.path, err)
			}
		}
	}
	damageOccupiedFrame(negSkippedSeg.path)
	negDB, negErr := Open(makeOpts(negDir))
	if negErr == nil {
		_ = negDB.Close()
		t.Fatalf("expected Open to reject torn skipped segment %s when recovery anchor %s is removed", negSkippedBase, negAnchorBase)
	}
	if !errors.Is(negErr, commitlog.ErrCorrupt) && !errors.Is(negErr, commitlog.ErrCommandWALTerminalTail) && !errors.Is(negErr, io.ErrUnexpectedEOF) {
		t.Fatalf("negative control Open error = %v, want WAL corruption error", negErr)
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
	if got := d.commandWALCleanupRemoved.Load(); got != uint64(removedWave1.Load()) {
		t.Fatalf("commandWALCleanupRemoved = %d, want %d (Wave 1 removals already crossed the inter-wave barrier)", got, removedWave1.Load())
	}
	if got := d.commandWALCleanupBytes.Load(); got == 0 {
		t.Fatalf("commandWALCleanupBytes = 0, want > 0 for barrier-synced Wave 1 removals")
	}
	if got := d.commandWALCleanupUnlinkedPending.Load(); got != 0 {
		t.Fatalf("commandWALCleanupUnlinkedPending = %d, want 0 when Wave 1 crossed barrier and Wave 2 did not mutate", got)
	}
	if got := d.commandWALCleanupBytesPending.Load(); got != 0 {
		t.Fatalf("commandWALCleanupBytesPending = %d, want 0 when Wave 1 crossed barrier and Wave 2 did not mutate", got)
	}
}

func TestCloseCommandWALCheckpointPrefixSyncsMixedDurableRelaxedSegment(t *testing.T) {
	if !commandWALDeletionBarrierSupportedFn() {
		t.Skip("platform does not support deletion directory sync barriers; relaxed checkpoints preserve all rotation syncs")
	}
	const (
		envChildFlag = "TREEDB_TEST_MIXED_DURABLE_RELAXED_CHILD"
		envChildDir  = "TREEDB_TEST_MIXED_DURABLE_RELAXED_DIR"
	)
	var durableKey [8]byte
	binary.BigEndian.PutUint64(durableKey[:], 0xffffffff)
	durableVal := bytes.Repeat([]byte{'D'}, 512)

	reopenOpts := func(p string, readOnly bool) Options {
		return Options{
			Dir:                             p,
			ReadOnly:                        readOnly,
			ResolvedProfile:                 ProfileCommandWALRelaxed,
			Durability:                      DurabilityWALOnRelaxed,
			MemtableMode:                    "cow_btree",
			CommandWAL:                      true,
			WALMaxSegmentBytes:              64 << 10,
			FreshRelaxedStandaloneWALStream: true,
			IndexOuterLeavesInValueLog:      true,
			DisableBackgroundPrune:          true,
			ValueLog:                        ValueLogOptions{PointerThreshold: 1 << 20},
		}
	}

	if os.Getenv(envChildFlag) == "1" {
		dir := os.Getenv(envChildDir)
		d, err := OpenForNativeSemanticOwner(reopenOpts(dir, false))
		if err != nil {
			t.Fatalf("OpenForNativeSemanticOwner: %v", err)
		}
		// Start with a synchronous (CommandDurabilityDurable) frame in a stream
		// WAL segment, then append relaxed frames into that same segment until
		// it rotates and produces additional pure-relaxed rotated segments plus
		// a non-empty active anchor segment.
		if err := d.SetSync(durableKey[:], durableVal); err != nil {
			t.Fatalf("SetSync durable seed: %v", err)
		}
		seedRelaxedCommandWALRange7055(t, d, 0, 16, 16, 'm')
		frontier := d.CommandWALNextLSN() - 1
		if got := waitForDurableRootThroughVisible7055(t, d); got < frontier {
			t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, frontier)
		}

		tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
		if err != nil {
			t.Fatalf("rotationFileViewThrough: %v", err)
		}
		var mixedTok, pureRelaxedTok *rootpublication.StableResourceToken
		for _, tok := range tokens {
			if tok.Reachability() != rootpublication.ReachabilityCommandWALRotated {
				continue
			}
			if tok.Frontier().MaxLSN > frontier-1 {
				continue
			}
			if !tok.AllRelaxedFrames() {
				if mixedTok == nil || tok.Generation() < mixedTok.Generation() {
					mixedTok = tok
				}
			} else if pureRelaxedTok == nil {
				pureRelaxedTok = tok
			}
		}
		if mixedTok == nil {
			t.Fatalf("expected rotated segment containing durable+relaxed frames with AllRelaxedFrames=false (tokens=%d)", len(tokens))
		}
		if pureRelaxedTok == nil {
			t.Fatalf("expected subsequent pure-relaxed rotated segment with AllRelaxedFrames=true (tokens=%d)", len(tokens))
		}
		if isCoveredRotatedWALToken(mixedTok, frontier-1) {
			t.Fatalf("mixed durable+relaxed segment %s must NOT qualify for covered rotation sync skip", mixedTok.ResourceID())
		}

		synced := make(map[string]int, len(tokens))
		d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
			synced[tok.ResourceID()]++
		}
		if err := d.CheckpointForImmediateCommandWALCleanup(); err != nil {
			t.Fatalf("CheckpointForImmediateCommandWALCleanup: %v", err)
		}
		if synced[mixedTok.ResourceID()] == 0 {
			t.Fatalf("mixed durable+relaxed segment %s skipped sync (got 0, want >= 1)", mixedTok.ResourceID())
		}
		if synced[pureRelaxedTok.ResourceID()] != 0 {
			t.Fatalf("pure-relaxed covered segment %s synced %d times, want 0", pureRelaxedTok.ResourceID(), synced[pureRelaxedTok.ResourceID()])
		}
		fmt.Printf("MIXED_SEG=%s\n", filepath.Base(mixedTok.DiagnosticPath()))
		// Exit without d.Close() so covered WAL segments stay on disk with their
		// original physical dependency inodes intact for parent crash recovery.
		os.Exit(0)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCloseCommandWALCheckpointPrefixSyncsMixedDurableRelaxedSegment$")
	cmd.Env = append(os.Environ(), envChildFlag+"=1", envChildDir+"="+dir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mixed-segment crash-exit child failed: %v\n%s", err, string(out))
	}
	var mixedBase string
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if p, ok := strings.CutPrefix(line, "MIXED_SEG="); ok {
			mixedBase = p
		}
	}
	if mixedBase == "" {
		t.Fatalf("expected MIXED_SEG from child\n%s", string(out))
	}

	// 1. Intact read-only reopen succeeds with original physical inodes and
	// preserves the durable key without cleaning up the retained WAL segments.
	intactDB, err := OpenForNativeSemanticOwner(reopenOpts(dir, true))
	if err != nil {
		t.Fatalf("intact read-only reopen failed: %v", err)
	}
	gotDurable, err := intactDB.Get(durableKey[:])
	_ = intactDB.Close()
	if err != nil || !bytes.Equal(gotDurable, durableVal) {
		t.Fatalf("intact reopen Get(durableKey) mismatch: err=%v len=%d", err, len(gotDurable))
	}

	// 2. Tear the final relaxed frame inside the mixed durable+relaxed segment
	// while keeping the valid later anchor intact; recovery MUST reject the
	// segment with WAL corruption because the earlier durable frame cleared
	// allRelaxed (proving why mixed segments must retain their sync barrier).
	tornMixedPath := filepath.Join(WALDirPath(dir), mixedBase)
	f, err := os.OpenFile(tornMixedPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", tornMixedPath, err)
	}
	logicalSize, err := commitlog.LogicalFileSize(f)
	if err != nil {
		_ = f.Close()
		t.Fatalf("LogicalFileSize(%s): %v", tornMixedPath, err)
	}
	fixed, err := commitlog.HasFixedWALMagic(f)
	if err != nil {
		_ = f.Close()
		t.Fatalf("HasFixedWALMagic(%s): %v", tornMixedPath, err)
	}
	off := logicalSize - 16
	if fixed {
		off += 4096
	}
	var buf [8]byte
	if _, err := f.ReadAt(buf[:], off); err != nil {
		_ = f.Close()
		t.Fatalf("ReadAt(%s@%d): %v", tornMixedPath, off, err)
	}
	for i := range buf {
		buf[i] ^= 0xff
	}
	if _, err := f.WriteAt(buf[:], off); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt(%s@%d): %v", tornMixedPath, off, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(%s): %v", tornMixedPath, err)
	}
	tornDB, tornErr := OpenForNativeSemanticOwner(reopenOpts(dir, false))
	if tornErr == nil {
		_ = tornDB.Close()
		t.Fatalf("expected Open to reject mixed durable+relaxed segment %s with torn relaxed suffix even with valid later anchor", mixedBase)
	}
	if !errors.Is(tornErr, commitlog.ErrCorrupt) && !errors.Is(tornErr, commitlog.ErrCommandWALTerminalTail) && !errors.Is(tornErr, io.ErrUnexpectedEOF) {
		t.Fatalf("torn mixed-segment Open error = %v, want WAL corruption error", tornErr)
	}
}

func TestReadCommandWALV2PhysicalFramesFixedWALMixedVsPureRelaxed(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed-container WAL creation unsupported on this platform")
	}

	makeEnvelope := func(t *testing.T, dur commitlog.CommandDurabilityClass, fill byte) commitlog.CommandEnvelope {
		t.Helper()
		payload, err := commitlog.EncodeRawKVBatchPayload([]commitlog.RawKVOperation{
			{Op: commitlog.RawKVOpSet, Key: []byte("key"), Value: bytes.Repeat([]byte{fill}, 1024)},
		})
		if err != nil {
			t.Fatalf("EncodeRawKVBatchPayload: %v", err)
		}
		return commitlog.CommandEnvelope{
			Version:         commitlog.CommandFrameVersionV2,
			Kind:            commitlog.CommandKindRawKVBatch,
			Scope:           commitlog.CommandScopeRawKV,
			DurabilityClass: dur,
			PayloadFormat:   commitlog.PayloadFormatRawKVBatchV1,
			Payload:         payload,
		}
	}

	setupTwoFixedSegments := func(t *testing.T, seg1First, seg1Second commitlog.CommandDurabilityClass, corruptSeg1Tail bool) ([]logSegment, string) {
		t.Helper()
		walDir := t.TempDir()
		j1, err := commitlog.OpenCommandJournal(walDir, commitlog.CommandJournalOptions{
			Lane:               0,
			SegmentSeq:         1,
			SegmentTargetBytes: 16 << 10,
			AllowFixedOnAPFS:   true,
			PreferExt4Stream:   false,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal(seg1): %v", err)
		}
		if _, err := j1.AppendCommand(makeEnvelope(t, seg1First, 'a')); err != nil {
			_ = j1.Close()
			t.Fatalf("AppendCommand(seg1,1): %v", err)
		}
		if _, err := j1.AppendCommand(makeEnvelope(t, seg1Second, 'b')); err != nil {
			_ = j1.Close()
			t.Fatalf("AppendCommand(seg1,2): %v", err)
		}
		if err := j1.Sync(); err != nil {
			_ = j1.Close()
			t.Fatalf("Sync(seg1): %v", err)
		}
		seg1Path := j1.Path()
		if err := j1.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}

		// Create valid active later anchor segment 2 with LSN 3 before corrupting seg1.
		j2, err := commitlog.OpenCommandJournal(walDir, commitlog.CommandJournalOptions{
			Lane:               0,
			SegmentSeq:         2,
			InitialLSN:         2,
			SegmentTargetBytes: 16 << 10,
			AllowFixedOnAPFS:   true,
			PreferExt4Stream:   false,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal(seg2): %v", err)
		}
		if _, err := j2.AppendCommand(makeEnvelope(t, commitlog.CommandDurabilityRelaxed, 'c')); err != nil {
			_ = j2.Close()
			t.Fatalf("AppendCommand(seg2,3): %v", err)
		}
		if err := j2.Sync(); err != nil {
			_ = j2.Close()
			t.Fatalf("Sync(seg2): %v", err)
		}
		if err := j2.Close(); err != nil {
			t.Fatalf("Close(seg2): %v", err)
		}

		// Verify seg1 is indeed a fixed-WAL container on every platform, then
		// optionally corrupt its second extent payload while keeping header + extent 0 intact.
		f, err := os.OpenFile(seg1Path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(seg1): %v", err)
		}
		fixed, err := commitlog.HasFixedWALMagic(f)
		if err != nil {
			_ = f.Close()
			t.Fatalf("HasFixedWALMagic(seg1): %v", err)
		}
		if !fixed {
			_ = f.Close()
			t.Fatalf("expected fixed WAL container for %s", seg1Path)
		}
		logicalSize, err := commitlog.LogicalFileSize(f)
		if err != nil {
			_ = f.Close()
			t.Fatalf("LogicalFileSize(seg1): %v", err)
		}
		if corruptSeg1Tail {
			// Flip bytes inside the second extent's payload (past extent 0) while
			// keeping the 4096-byte container header and first extent intact.
			off := int64(4096) + logicalSize - 16
			var buf [8]byte
			if _, err := f.ReadAt(buf[:], off); err != nil {
				_ = f.Close()
				t.Fatalf("ReadAt(seg1@%d): %v", off, err)
			}
			for i := range buf {
				buf[i] ^= 0xff
			}
			if _, err := f.WriteAt(buf[:], off); err != nil {
				_ = f.Close()
				t.Fatalf("WriteAt(seg1@%d): %v", off, err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}

		segments, err := listSegmentsInDirWithDeferCorruptCommandSize(walDir, true)
		if err != nil {
			t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
		}
		return segments, seg1Path
	}

	t.Run("mixed_durable_relaxed_fixed_wal_rejected", func(t *testing.T) {
		segments, _ := setupTwoFixedSegments(t, commitlog.CommandDurabilityDurable, commitlog.CommandDurabilityRelaxed, true)
		_, _, err := readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("mixed durable+relaxed fixed WAL err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("relaxed_then_torn_durable_fixed_wal_rejected", func(t *testing.T) {
		segments, _ := setupTwoFixedSegments(t, commitlog.CommandDurabilityRelaxed, commitlog.CommandDurabilityDurable, true)
		_, _, err := readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("relaxed+torn-durable fixed WAL err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("pure_relaxed_fixed_wal_covered_tail_tolerated", func(t *testing.T) {
		segments, seg1Path := setupTwoFixedSegments(t, commitlog.CommandDurabilityRelaxed, commitlog.CommandDurabilityRelaxed, true)
		_, repairs, err := readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
		if err != nil {
			t.Fatalf("pure-relaxed covered fixed WAL err=%v, want nil", err)
		}
		if len(repairs) != 1 || repairs[0].Path != seg1Path || repairs[0].CompleteEnd != 0 {
			t.Fatalf("repairs=%+v want [{Path:%s CompleteEnd:0}]", repairs, seg1Path)
		}
	})

	t.Run("pure_relaxed_fixed_wal_uncovered_leading_lsn_rejected", func(t *testing.T) {
		segments, _ := setupTwoFixedSegments(t, commitlog.CommandDurabilityRelaxed, commitlog.CommandDurabilityRelaxed, true)
		// appliedLSN=1 means seg2 firstLSN=3 > appliedLSN+1, so seg1 is NOT covered.
		_, _, err := readCommandWALV2PhysicalFramesWithRepair(segments, 1, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("uncovered pure-relaxed fixed WAL err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("pure_relaxed_fixed_wal_intact_extent_after_damaged_extent_overlapping_anchor_rejected", func(t *testing.T) {
		// Isolate MaxValidLSN propagation from the anchor upper-bound check:
		// seg1 has damaged extent 0 (LSN 1) + intact relaxed extent 1 (LSN 2),
		// while seg2 starts at LSN 2 and appliedLSN=1 (so seg2 firstLSN=2 <= appliedLSN+1
		// satisfies the anchor check, and ONLY the propagated MaxValidLSN=2 rejects repair).
		walDir := t.TempDir()
		j1, err := commitlog.OpenCommandJournal(walDir, commitlog.CommandJournalOptions{
			Lane:               0,
			SegmentSeq:         1,
			SegmentTargetBytes: 16 << 10,
			AllowFixedOnAPFS:   true,
			PreferExt4Stream:   false,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal(seg1): %v", err)
		}
		if _, err := j1.AppendCommand(makeEnvelope(t, commitlog.CommandDurabilityRelaxed, 'a')); err != nil {
			_ = j1.Close()
			t.Fatalf("AppendCommand(seg1,1): %v", err)
		}
		if _, err := j1.AppendCommand(makeEnvelope(t, commitlog.CommandDurabilityRelaxed, 'b')); err != nil {
			_ = j1.Close()
			t.Fatalf("AppendCommand(seg1,2): %v", err)
		}
		if err := j1.Sync(); err != nil {
			_ = j1.Close()
			t.Fatalf("Sync(seg1): %v", err)
		}
		seg1Path := j1.Path()
		if err := j1.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}

		// Write seg2 in an isolated directory with LSN 2 so it overlaps seg1's
		// intact extent 1 (LSN 2) while satisfying firstLSN <= appliedLSN+1.
		seg2Dir := t.TempDir()
		j2, err := commitlog.OpenCommandJournal(seg2Dir, commitlog.CommandJournalOptions{
			Lane:               0,
			SegmentSeq:         2,
			InitialLSN:         1,
			SegmentTargetBytes: 16 << 10,
			AllowFixedOnAPFS:   true,
			PreferExt4Stream:   false,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal(seg2): %v", err)
		}
		if _, err := j2.AppendCommand(makeEnvelope(t, commitlog.CommandDurabilityRelaxed, 'c')); err != nil {
			_ = j2.Close()
			t.Fatalf("AppendCommand(seg2,2): %v", err)
		}
		if err := j2.Sync(); err != nil {
			_ = j2.Close()
			t.Fatalf("Sync(seg2): %v", err)
		}
		seg2Src := j2.Path()
		if err := j2.Close(); err != nil {
			t.Fatalf("Close(seg2): %v", err)
		}
		seg2Bytes, err := os.ReadFile(seg2Src)
		if err != nil {
			t.Fatalf("ReadFile(seg2): %v", err)
		}
		if err := os.WriteFile(filepath.Join(walDir, filepath.Base(seg2Src)), seg2Bytes, 0o600); err != nil {
			t.Fatalf("WriteFile(seg2): %v", err)
		}

		// Corrupt extent 0 payload body (after its 96B witness + 64B frame header)
		// while leaving extent 1 (LSN 2) completely intact.
		f, err := os.OpenFile(seg1Path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(seg1): %v", err)
		}
		off := int64(4096 + 96 + 256)
		var buf [8]byte
		if _, err := f.ReadAt(buf[:], off); err != nil {
			_ = f.Close()
			t.Fatalf("ReadAt(seg1@%d): %v", off, err)
		}
		for i := range buf {
			buf[i] ^= 0xff
		}
		if _, err := f.WriteAt(buf[:], off); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt(seg1@%d): %v", off, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}

		segments, err := listSegmentsInDirWithDeferCorruptCommandSize(walDir, true)
		if err != nil {
			t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
		}
		// appliedLSN=1: anchor seg2 starts at 2 <= appliedLSN+1, but seg1 has
		// intact extent 1 at LSN 2 > appliedLSN (and overlapping seg2).
		_, _, err = readCommandWALV2PhysicalFramesWithRepair(segments, 1, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("damaged extent0 + intact unapplied extent1 err=%v, want commitlog.ErrCorrupt", err)
		}
		// appliedLSN=2: even though MaxValidLSN(2) <= appliedLSN(2), seg2 starts
		// at LSN 2 <= previousLSN(2), exercising the propagated overlap guard.
		_, _, err = readCommandWALV2PhysicalFramesWithRepair(segments, 2, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("damaged extent0 + overlapping anchor err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("invalid_relaxed_frontier_on_durable_fixed_wal_rejected", func(t *testing.T) {
		segments, seg1Path := setupTwoFixedSegments(t, commitlog.CommandDurabilityDurable, commitlog.CommandDurabilityRelaxed, false)
		// Write an unaligned relaxedFrontier at header offset 40..48 while
		// leaving the fixed-WAL header CRC and StoreID intact.
		f, err := os.OpenFile(seg1Path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(seg1): %v", err)
		}
		var badFrontier [8]byte
		binary.LittleEndian.PutUint64(badFrontier[:], 4096+7)
		if _, err := f.WriteAt(badFrontier[:], 40); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt(relaxedFrontier): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}
		segments, err = listSegmentsInDirWithDeferCorruptCommandSize(filepath.Dir(seg1Path), true)
		if err != nil {
			t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
		}
		_, _, err = readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("invalid relaxedFrontier durable fixed WAL err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("durable_extent_flipped_to_relaxed_rejected", func(t *testing.T) {
		_, seg1Path := setupTwoFixedSegments(t, commitlog.CommandDurabilityDurable, commitlog.CommandDurabilityRelaxed, false)
		// Flip extent 0's V2 DurabilityClass from Durable to Relaxed (breaking payload CRC).
		// Witness lacks fixedWALWitnessFlagAllRelaxed, so recovery MUST fail closed.
		f, err := os.OpenFile(seg1Path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(seg1): %v", err)
		}
		var relaxedClass [2]byte
		binary.LittleEndian.PutUint16(relaxedClass[:], uint16(commitlog.CommandDurabilityRelaxed))
		if _, err := f.WriteAt(relaxedClass[:], 4096+96+8+54); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt(durabilityClass): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}
		segments, err := listSegmentsInDirWithDeferCorruptCommandSize(filepath.Dir(seg1Path), true)
		if err != nil {
			t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
		}
		_, _, err = readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("durable extent flipped to relaxed err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("zero_gap_hiding_surviving_durable_extent_rejected", func(t *testing.T) {
		_, seg1Path := setupTwoFixedSegments(t, commitlog.CommandDurabilityRelaxed, commitlog.CommandDurabilityDurable, false)
		// Zero extent 0's 96-byte witness while durable extent 1 survives beyond it.
		f, err := os.OpenFile(seg1Path, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile(seg1): %v", err)
		}
		var zeroWitness [96]byte
		if _, err := f.WriteAt(zeroWitness[:], 4096); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt(zeroWitness): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}
		segments, err := listSegmentsInDirWithDeferCorruptCommandSize(filepath.Dir(seg1Path), true)
		if err != nil {
			t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
		}
		_, _, err = readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("zero-gap hiding surviving durable extent err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("stream_corrupt_store_id_open_error_not_repaired_as_fixed_wal", func(t *testing.T) {
		walDir := t.TempDir()
		seg1Path := filepath.Join(walDir, commitlog.CommandSegmentName(0, 1))
		// Write a stream WAL with a StoreID header record whose CRC is corrupted,
		// causing NewReaderWithOptions to fail with ErrCorrupt at open time.
		sw, err := commitlog.NewWriterWithOptions(seg1Path, commitlog.Options{StoreID: 0x12345678})
		if err != nil {
			t.Fatalf("NewWriterWithOptions(seg1): %v", err)
		}
		env1 := makeEnvelope(t, commitlog.CommandDurabilityDurable, 'd')
		env1.LSN = 1
		if err := sw.AppendCommandV2(env1); err != nil {
			_ = sw.Close()
			t.Fatalf("AppendCommandV2(seg1): %v", err)
		}
		if err := sw.Close(); err != nil {
			t.Fatalf("Close(seg1): %v", err)
		}
		raw, err := os.ReadFile(seg1Path)
		if err != nil {
			t.Fatalf("ReadFile(seg1): %v", err)
		}
		// Flip a byte in the stream StoreID record CRC (bytes 4..8).
		raw[4] ^= 0xff
		if err := os.WriteFile(seg1Path, raw, 0o600); err != nil {
			t.Fatalf("WriteFile(seg1): %v", err)
		}
		// Create valid active later anchor segment 2 with LSN 2.
		seg2Path := filepath.Join(walDir, commitlog.CommandSegmentName(0, 2))
		sw2, err := commitlog.NewWriterWithOptions(seg2Path, commitlog.Options{})
		if err != nil {
			t.Fatalf("NewWriterWithOptions(seg2): %v", err)
		}
		env2 := makeEnvelope(t, commitlog.CommandDurabilityRelaxed, 'e')
		env2.LSN = 2
		if err := sw2.AppendCommandV2(env2); err != nil {
			_ = sw2.Close()
			t.Fatalf("AppendCommandV2(seg2): %v", err)
		}
		if err := sw2.Close(); err != nil {
			t.Fatalf("Close(seg2): %v", err)
		}
		segments, err := listSegmentsInDirWithDeferCorruptCommandSize(walDir, true)
		if err != nil {
			t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
		}
		_, _, err = readCommandWALV2PhysicalFramesWithRepair(segments, 2, 64<<10, nil, true)
		if !errors.Is(err, commitlog.ErrCorrupt) {
			t.Fatalf("stream with corrupt StoreID record err=%v, want commitlog.ErrCorrupt", err)
		}
	})

	t.Run("incomplete_relaxed_with_covered_relaxed_vs_durable_successor", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			succClass commitlog.CommandDurabilityClass
			wantErr   bool
		}{
			{"relaxed_successor_repaired", commitlog.CommandDurabilityRelaxed, false},
			{"durable_successor_rejected", commitlog.CommandDurabilityDurable, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				segments, seg1Path := setupTwoFixedSegments(t, commitlog.CommandDurabilityRelaxed, tc.succClass, false)
				// Make extent 0 (LSN 1) a torn incomplete relaxed frame (corrupt tail byte
				// + zero footer) while leaving extent 1 (LSN 2) completely intact.
				raw, err := os.ReadFile(seg1Path)
				if err != nil {
					t.Fatalf("ReadFile(seg1): %v", err)
				}
				ext0Len := int64(binary.LittleEndian.Uint64(raw[4096+40 : 4096+48]))
				ext0End := int64(binary.LittleEndian.Uint64(raw[4096+48 : 4096+56]))
				raw[4096+96+ext0Len-8] ^= 0xff
				clear(raw[ext0End-96 : ext0End])
				if err := os.WriteFile(seg1Path, raw, 0o600); err != nil {
					t.Fatalf("WriteFile(seg1): %v", err)
				}
				segments, err = listSegmentsInDirWithDeferCorruptCommandSize(filepath.Dir(seg1Path), true)
				if err != nil {
					t.Fatalf("listSegmentsInDirWithDeferCorruptCommandSize: %v", err)
				}
				_, repairs, err := readCommandWALV2PhysicalFramesWithRepair(segments, 3, 64<<10, nil, true)
				if tc.wantErr {
					if !errors.Is(err, commitlog.ErrCorrupt) {
						t.Fatalf("incomplete relaxed + durable successor err=%v, want commitlog.ErrCorrupt", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("incomplete relaxed + covered relaxed successor err=%v, want nil", err)
				}
				if len(repairs) != 1 || repairs[0].Path != seg1Path || repairs[0].CompleteEnd != 0 {
					t.Fatalf("repairs=%+v want [{Path:%s CompleteEnd:0}]", repairs, seg1Path)
				}
			})
		}
	})
}
