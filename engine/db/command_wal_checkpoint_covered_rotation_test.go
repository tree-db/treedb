package db

import (
	"bytes"
	"encoding/binary"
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
	if err := d.CheckpointAndConvergeCommandWAL(); err != nil {
		t.Fatalf("CheckpointAndConvergeCommandWAL: %v", err)
	}
	syncsAfter := commandWALFileSyncCalls(t, d)
	if delta := syncsAfter - syncsBefore; delta != 1 {
		t.Fatalf("expected covered relaxed CheckpointAndConvergeCommandWAL to skip N-1 superseded rotation syncs and keep exactly 1 durable anchor sync (rotatedBefore=%d): before=%d after=%d delta=%d", rotatedBefore, syncsBefore, syncsAfter, delta)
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
		for _, tok := range earlierTokens {
			if synced[tok.ResourceID()] == 0 {
				skippedEarlier++
			}
		}
		if skippedEarlier == 0 {
			t.Fatalf("child expected CheckpointForImmediateCommandWALCleanup to skip syncing at least one earlier covered segment (earlier=%d)", len(earlierTokens))
		}
		// Exit immediately WITHOUT calling d.Close() so Close cannot run
		// covered-segment cleanup before the parent inspects the WAL namespace
		// and reopens from the crashed post-checkpoint state.
		os.Exit(0)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCloseCommandWALCheckpointPrefixPreservesDurableAnchorWhenCleanupDeclines$")
	cmd.Env = append(os.Environ(), envChildFlag+"=1", envChildDir+"="+dir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("crash-exit child failed: %v\n%s", err, string(out))
	}

	// Verify covered rotated WAL segments remain on disk (Close did not clean them).
	segs, err := listWALSegments(dir)
	if err != nil {
		t.Fatalf("listWALSegments(%s): %v", dir, err)
	}
	cmdSegs := 0
	for _, seg := range segs {
		if !seg.valueLog && isCommandWALLaneSegment(seg) && strings.HasPrefix(filepath.Base(seg.path), "commit-") {
			cmdSegs++
		}
	}
	if cmdSegs < 3 {
		t.Fatalf("expected >= 3 command WAL segments retained on disk after crash-exit before cleanup, got %d", cmdSegs)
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

	// Write ONE large batch (256 KiB > 4x 64 KiB WALMaxSegmentBytes) so multiple
	// rotated WAL segments accumulate under a SINGLE CommitSeq. WaitThrough then
	// publishes only one root slot while the older recoverable root slot remains
	// at AppliedCommandLSN == 0.
	b := d.NewBatch()
	for i := 0; i < 256; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		if err := b.Set(k[:], relaxedRotatedCommandWALTestValue('u', i)); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	frontier := d.CommandWALNextLSN() - 1
	tokens, err := d.commandWALDebt.rotationFileViewThrough(frontier)
	if err != nil {
		t.Fatalf("rotationFileViewThrough: %v", err)
	}
	if len(tokens) < 2 {
		t.Fatalf("expected >= 2 rotated WAL tokens before checkpoint, got %d", len(tokens))
	}

	synced := make(map[string]int, len(tokens))
	d.commandWALDebt.testObserveRotationFileSync = func(tok *rootpublication.StableResourceToken) {
		synced[tok.ResourceID()]++
	}
	defer func() { d.commandWALDebt.testObserveRotationFileSync = nil }()

	// Because the older recoverable slot still has AppliedCommandLSN=0 (not yet
	// converged by RefreshCommandWALCheckpointFallback), CheckpointForImmediateCommandWALCleanup
	// must NOT skip syncing rotated WAL segments needed if recovery selects the older slot.
	if err := d.CheckpointForImmediateCommandWALCleanup(); err != nil {
		t.Fatalf("CheckpointForImmediateCommandWALCleanup: %v", err)
	}
	if got := d.durableRootAppliedCommandLSN(); got != 0 {
		t.Fatalf("expected unconverged older slot durableRootAppliedCommandLSN=0, got %d", got)
	}
	for _, tok := range tokens {
		if synced[tok.ResourceID()] == 0 {
			t.Fatalf("rotated WAL token %s skipped sync while older recoverable root slot had not converged", tok.ResourceID())
		}
	}
}
