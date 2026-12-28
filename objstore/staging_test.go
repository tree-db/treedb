package objstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/db"
	"treedb.dev/internal/crypto"
)

func openStagingTestDB(t *testing.T, dir string) *treedb.DB {
	t.Helper()
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dir)
	opts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%q): %v", dir, err)
	}
	if err := d.SetSync([]byte("seed"), bytes.Repeat([]byte("staging-"), 32)); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	return d
}

func TestStageSnapshot_DetectsNewImmutableSegmentBeforeIndexCopy(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	vlogDir := filepath.Join(srcDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("root-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l0-000001.log"), []byte("seg-1"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Create a new immutable .log segment and publish a new index.db referencing
	// it after the initial walkSnapshotFiles but before index.db is copied.
	injected := false
	err := populateSnapshotStageOnceWithHook(ctx, srcDir, dstDir, func() {
		injected = true
		if err := os.WriteFile(filepath.Join(vlogDir, "value-l0-000002.log"), []byte("seg-2"), 0o600); err != nil {
			t.Errorf("write seg-2: %v", err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("root-v2-refs-seg-2"), 0o600); err != nil {
			t.Errorf("update index.db: %v", err)
		}
	})
	if !injected {
		t.Fatal("expected hook to execute")
	}
	if err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("expected immutable file inventory change error, got: %v", err)
	}

	// Retry (without interleaving) must succeed and include the new segment + root-v2.
	if err := clearDirContents(dstDir); err != nil {
		t.Fatal(err)
	}
	if err := populateSnapshotStageOnceWithHook(ctx, srcDir, dstDir, nil); err != nil {
		t.Fatalf("retry populateSnapshotStageOnceWithHook: %v", err)
	}
	gotIdx, err := os.ReadFile(filepath.Join(dstDir, "index.db"))
	if err != nil || string(gotIdx) != "root-v2-refs-seg-2" {
		t.Fatalf("staged index.db = (%q, %v), want root-v2-refs-seg-2", gotIdx, err)
	}
	gotSeg2, err := os.ReadFile(filepath.Join(dstDir, "value_vlog", "value-l0-000002.log"))
	if err != nil || string(gotSeg2) != "seg-2" {
		t.Fatalf("staged seg-2 = (%q, %v), want seg-2", gotSeg2, err)
	}
}

func TestStageSnapshot_DetectsImmutableSegmentGrowth(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	vlogDir := filepath.Join(srcDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("root-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(vlogDir, "value-l0-000001.log")
	if err := os.WriteFile(segPath, []byte("seg-1"), 0o600); err != nil {
		t.Fatal(err)
	}

	err := populateSnapshotStageOnceWithHook(ctx, srcDir, dstDir, func() {
		if err := os.WriteFile(segPath, []byte("seg-1-appended-bytes"), 0o600); err != nil {
			t.Errorf("grow seg-1: %v", err)
		}
	})
	if err != nil {
		return
	}
	got, rErr := os.ReadFile(filepath.Join(dstDir, "value_vlog", "value-l0-000001.log"))
	if rErr != nil || string(got) != "seg-1-appended-bytes" {
		t.Fatalf("staged seg-1 = (%q, %v), want seg-1-appended-bytes", got, rErr)
	}
}

func TestStageSnapshot_CopiesLogSegmentsAndResolvesSymlinkedDBDir(t *testing.T) {
	ctx := context.Background()
	realDir := t.TempDir()
	vlogDir := filepath.Join(realDir, "value_vlog")
	colDir := filepath.Join(realDir, "column_assets")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(colDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(realDir, "index.db"), []byte("root-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	logSrc := filepath.Join(vlogDir, "value-l0-000001.log")
	if err := os.WriteFile(logSrc, []byte("seg-1"), 0o600); err != nil {
		t.Fatal(err)
	}
	tcaSrc := filepath.Join(colDir, "part-000001.tca")
	if err := os.WriteFile(tcaSrc, []byte("asset-1"), 0o600); err != nil {
		t.Fatal(err)
	}

	linkDir := filepath.Join(t.TempDir(), "db-symlink")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	stageDir := t.TempDir()
	resolved, err := filepath.EvalSymlinks(filepath.Clean(linkDir))
	if err != nil {
		t.Fatalf("EvalSymlinks: %v", err)
	}
	if err := populateSnapshotStageOnce(ctx, resolved, stageDir); err != nil {
		t.Fatalf("populateSnapshotStageOnce: %v", err)
	}

	// .log must be copied (not hardlinked) so later live appends cannot mutate staged bytes.
	logDst := filepath.Join(stageDir, "value_vlog", "value-l0-000001.log")
	srcLogInfo, err := os.Stat(logSrc)
	if err != nil {
		t.Fatal(err)
	}
	dstLogInfo, err := os.Stat(logDst)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(srcLogInfo, dstLogInfo) {
		t.Fatal("expected .log segment to be copied, not hardlinked")
	}
	f, err := os.OpenFile(logSrc, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("-appended"); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	gotLog, err := os.ReadFile(logDst)
	if err != nil || string(gotLog) != "seg-1" {
		t.Fatalf("staged .log mutated after live append: got=%q err=%v", gotLog, err)
	}

	// Live .tca column assets must also be copied (not hardlinked) so later
	// appends to owned segments cannot mutate staged snapshot bytes.
	tcaDst := filepath.Join(stageDir, "column_assets", "part-000001.tca")
	srcTCAInfo, err := os.Stat(tcaSrc)
	if err != nil {
		t.Fatal(err)
	}
	dstTCAInfo, err := os.Stat(tcaDst)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(srcTCAInfo, dstTCAInfo) {
		t.Fatal("expected .tca asset to be copied, not hardlinked")
	}
	tcaF, err := os.OpenFile(tcaSrc, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tcaF.WriteString("-appended"); err != nil {
		_ = tcaF.Close()
		t.Fatal(err)
	}
	_ = tcaF.Close()
	gotTCA, err := os.ReadFile(tcaDst)
	if err != nil || string(gotTCA) != "asset-1" {
		t.Fatalf("staged .tca mutated after live append: got=%q err=%v", gotTCA, err)
	}

	// Exercise StageSnapshotDir end-to-end on a live symlinked TreeDB directory
	// and verify a post-stage append to a .tca asset does not alter the stage.
	realDBDir := filepath.Join(t.TempDir(), "real-db")
	d := openStagingTestDB(t, realDBDir)
	defer func() { _ = d.Close() }()
	liveColDir := filepath.Join(realDBDir, "column_assets")
	if err := os.MkdirAll(liveColDir, 0o755); err != nil {
		t.Fatal(err)
	}
	liveTCASrc := filepath.Join(liveColDir, "live-000001.tca")
	if err := os.WriteFile(liveTCASrc, []byte("live-asset-v1"), 0o600); err != nil {
		t.Fatal(err)
	}
	symDBDir := filepath.Join(t.TempDir(), "db-link")
	if err := os.Symlink(realDBDir, symDBDir); err != nil {
		t.Fatalf("symlink db dir: %v", err)
	}
	staged, cleanup, err := StageSnapshotDir(ctx, symDBDir, StageDirOptions{
		Checkpoint: func(context.Context) error { return d.Checkpoint() },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir on symlinked dbDir: %v", err)
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(staged, "index.db")); err != nil {
		t.Fatalf("expected index.db in staged symlink snapshot: %v", err)
	}
	tf, err := os.OpenFile(liveTCASrc, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tf.WriteString("-mutated"); err != nil {
		_ = tf.Close()
		t.Fatal(err)
	}
	_ = tf.Close()
	gotLiveTCA, err := os.ReadFile(filepath.Join(staged, "column_assets", "live-000001.tca"))
	if err != nil || string(gotLiveTCA) != "live-asset-v1" {
		t.Fatalf("StageSnapshotDir staged .tca mutated after live append: got=%q err=%v", gotLiveTCA, err)
	}
}

func TestStageSnapshot_BudgetAndOptions(t *testing.T) {
	ctx := context.Background()
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	dbDir := filepath.Join(t.TempDir(), "live-db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	// Explicit StagingRoot placement, prefix, and cleanup.
	checkpointCalled := false
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		Checkpoint: func(context.Context) error {
			checkpointCalled = true
			return d.Checkpoint()
		},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	if !checkpointCalled {
		t.Fatal("expected Checkpoint callback to run")
	}
	// Staged directory itself must stay pure (no owner LOCK or nonce dotfile inside staged).
	if _, err := os.Stat(filepath.Join(staged, snapshotStageLockFileName)); !os.IsNotExist(err) {
		cleanup()
		t.Fatalf("expected no owner LOCK inside staged dir %q, stat err=%v", staged, err)
	}
	if _, err := os.Stat(filepath.Join(staged, stageNonceFileName)); !os.IsNotExist(err) {
		cleanup()
		t.Fatalf("expected no nonce file inside staged dir %q, stat err=%v", staged, err)
	}
	stageRootDir := staged
	if stageDirLockSupported {
		if filepath.Base(staged) != "data" {
			cleanup()
			t.Fatalf("expected pure data subdir when locked, got %q", staged)
		}
		stageRootDir = filepath.Dir(staged)
		if _, err := os.Stat(stageOwnerLockPath(stageRootDir)); err != nil {
			cleanup()
			t.Fatalf("expected sibling owner lock %q while active, stat err=%v", stageOwnerLockPath(stageRootDir), err)
		}
		if _, err := os.Stat(filepath.Join(stageRootDir, stageNonceFileName)); err != nil {
			cleanup()
			t.Fatalf("expected per-stage nonce file in %q while active, stat err=%v", stageRootDir, err)
		}
	}
	parentInfo, pErr := os.Stat(filepath.Dir(stageRootDir))
	rootInfo, rErr := os.Stat(stagingRoot)
	if pErr != nil || rErr != nil || !os.SameFile(parentInfo, rootInfo) {
		cleanup()
		t.Fatalf("stage root dir %q not created inside stagingRoot %q (parentErr=%v rootErr=%v)", stageRootDir, stagingRoot, pErr, rErr)
	}
	if !strings.HasPrefix(filepath.Base(stageRootDir), snapshotStageDirPrefix) {
		cleanup()
		t.Fatalf("stage root dir %q missing prefix %q", stageRootDir, snapshotStageDirPrefix)
	}
	cleanup()
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("expected staged dir %q removed on cleanup, err=%v", staged, err)
	}
	if _, err := os.Stat(stageRootDir); !os.IsNotExist(err) {
		t.Fatalf("expected stage root dir %q removed on cleanup, err=%v", stageRootDir, err)
	}
	if _, err := os.Stat(stageOwnerLockPath(stageRootDir)); !os.IsNotExist(err) {
		t.Fatalf("expected sibling owner lock %q removed on cleanup, err=%v", stageOwnerLockPath(stageRootDir), err)
	}

	// Enforce MaxBytes: tiny budget must fail with ErrStagingBudgetExceeded and clean up.
	beforeEntries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	if stagedOver, cleanupOver, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		MaxBytes:    8,
		Checkpoint:  func(context.Context) error { return d.Checkpoint() },
	}); err == nil {
		cleanupOver()
		t.Fatalf("expected ErrStagingBudgetExceeded for 8-byte cap, got dir=%q", stagedOver)
	} else if !errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("expected ErrStagingBudgetExceeded, got %v", err)
	}
	afterEntries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("stagingRoot leaked temp dir on budget failure: before=%d after=%d", len(beforeEntries), len(afterEntries))
	}

	// Verify copied .tca assets count toward MaxBytes estimate and fail cleanly when over budget.
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(srcDir, "column_assets"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("idx"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "column_assets", "big.tca"), bytes.Repeat([]byte("t"), 1024), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := populateSnapshotStageOnceWithHookAndBudget(ctx, srcDir, dstDir, 16, nil); !errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("expected copied .tca to count toward MaxBytes and return ErrStagingBudgetExceeded, got err=%v", err)
	}
	if err := populateSnapshotStageOnceWithHookAndBudget(ctx, srcDir, dstDir, 3+1024, nil); err != nil {
		t.Fatalf("expected exact MaxBytes (index.db + .tca) to succeed, got err=%v", err)
	}

	// Verify streaming byte budget also fails cleanly during copyFileWithDigest.
	streamSrc := t.TempDir()
	streamDst := t.TempDir()
	if err := os.WriteFile(filepath.Join(streamSrc, "index.db"), bytes.Repeat([]byte("a"), 64), 0o600); err != nil {
		t.Fatal(err)
	}
	budget := &stagingByteBudget{max: 32}
	buf := make([]byte, 16)
	if _, err := copyFileWithDigest(ctx, "index.db", filepath.Join(streamSrc, "index.db"), filepath.Join(streamDst, "index.db"), buf, budget); !errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("expected streaming copy ErrStagingBudgetExceeded, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(streamDst, "index.db")); !os.IsNotExist(err) {
		t.Fatalf("expected partial dst file removed on budget error, stat err=%v", err)
	}

	// Error cases: empty dbDir, negative MaxBytes, checkpoint error, cancelled ctx.
	if _, _, err := StageSnapshotDir(ctx, "  ", StageDirOptions{}); err == nil {
		t.Fatal("expected error for empty dbDir")
	}
	if _, _, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{MaxBytes: -1}); err == nil {
		t.Fatal("expected error for negative MaxBytes")
	}
	sentinel := errors.New("checkpoint boom")
	if _, _, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		Checkpoint: func(context.Context) error { return sentinel },
	}); !errors.Is(err, sentinel) {
		t.Fatalf("expected checkpoint error %v, got %v", sentinel, err)
	}
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := StageSnapshotDir(cancelledCtx, dbDir, StageDirOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestStageSnapshot_ClosedDBFastPath(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "closed-db")
	d := openStagingTestDB(t, dbDir)
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	stagingRoot := filepath.Join(t.TempDir(), "stage")
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{StagingRoot: stagingRoot})
	if err != nil {
		t.Fatalf("StageSnapshotDir(closed): %v", err)
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(staged, "index.db")); err != nil {
		t.Fatalf("expected index.db in staged closed snapshot: %v", err)
	}
}

func TestStageSnapshot_LiveLockedDBRequiresCheckpoint(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "live-no-checkpoint")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{StagingRoot: stagingRoot}); err == nil {
		cleanup()
		t.Fatalf("expected error for live locked DB without Checkpoint, got dir=%q", dir)
	} else if !errors.Is(err, db.ErrLocked) {
		t.Fatalf("expected wrapped db.ErrLocked, got %v", err)
	}
	after, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range after {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot leaked temp dir %q when live DB lacked Checkpoint", entry.Name())
		}
	}
}

func TestStageSnapshot_RejectsSymlinkedStorageDir(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// Replace value_vlog with a symlink to an external directory holding its contents.
	vlogDir := filepath.Join(dbDir, "value_vlog")
	extVlog := filepath.Join(t.TempDir(), "ext-value-vlog")
	if err := os.Rename(vlogDir, extVlog); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(extVlog, vlogDir); err != nil {
		t.Fatalf("symlink value_vlog: %v", err)
	}

	stagingRoot := filepath.Join(t.TempDir(), "stage")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{StagingRoot: stagingRoot}); err == nil {
		cleanup()
		t.Fatalf("expected error for symlinked value_vlog dir, got dir=%q", dir)
	} else if !strings.Contains(err.Error(), "symlink") || !strings.Contains(err.Error(), "value_vlog") {
		t.Fatalf("expected symlink value_vlog error, got %v", err)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot leaked temp dir %q after symlink rejection", entry.Name())
		}
	}

	// A symlinked wal/ directory must still be skipped without error.
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("idx"), 0o600); err != nil {
		t.Fatal(err)
	}
	extWAL := filepath.Join(t.TempDir(), "ext-wal")
	if err := os.MkdirAll(extWAL, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(extWAL, filepath.Join(srcDir, "wal")); err != nil {
		t.Fatal(err)
	}
	if err := populateSnapshotStageOnce(ctx, srcDir, dstDir); err != nil {
		t.Fatalf("expected symlinked wal/ to be skipped cleanly, got %v", err)
	}
}

func TestStageSnapshot_RejectsUnfinishedIndexSwap(t *testing.T) {
	ctx := context.Background()
	for _, artifact := range indexSwapArtifactNames {
		t.Run(artifact, func(t *testing.T) {
			srcDir := t.TempDir()
			dstDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("root-v1"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(srcDir, artifact), []byte("swap-in-progress"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := populateSnapshotStageOnce(ctx, srcDir, dstDir); !errors.Is(err, errUnfinishedIndexSwap) {
				t.Fatalf("expected errUnfinishedIndexSwap for %s, got %v", artifact, err)
			}
		})
	}

	// End-to-end live DB with index.db.new.ready fails closed after retries.
	dbDir := filepath.Join(t.TempDir(), "live-swap")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	if err := os.WriteFile(filepath.Join(dbDir, "index.db.new.ready"), []byte("pending"), 0o600); err != nil {
		t.Fatal(err)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		Checkpoint: func(context.Context) error { return d.Checkpoint() },
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for live DB with index.db.new.ready, got dir=%q", dir)
	} else if !errors.Is(err, errUnfinishedIndexSwap) {
		t.Fatalf("expected wrapped errUnfinishedIndexSwap, got %v", err)
	}
}

func TestStageSnapshot_DistinctVolumesAndSameFileAncestors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		baseVol string
		tgtVol  string
		want    bool
	}{
		{name: "different_drive_letters", baseVol: "D:", tgtVol: "C:", want: true},
		{name: "same_drive_different_case", baseVol: "C:", tgtVol: "c:", want: false},
		{name: "non_volume_posix", baseVol: "", tgtVol: "", want: false},
		{name: "one_empty_one_volume", baseVol: "D:", tgtVol: "", want: true},
		{name: "distinct_unc_shares", baseVol: `\\srv\a`, tgtVol: `\\srv\b`, want: true},
	} {
		if got := hasDistinctWindowsVolumes(tc.baseVol, tc.tgtVol); got != tc.want {
			t.Errorf("%s: hasDistinctWindowsVolumes(%q, %q) = %t, want %t", tc.name, tc.baseVol, tc.tgtVol, got, tc.want)
		}
	}

	// Ancestor os.SameFile detects directory aliases even when lexical paths differ.
	realBase := filepath.Join(t.TempDir(), "Store")
	if err := os.MkdirAll(realBase, 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(t.TempDir(), "store-alias")
	if err := os.Symlink(realBase, alias); err != nil {
		t.Fatal(err)
	}
	inside, err := isSameOrWithinDir(realBase, filepath.Join(alias, "nested", "nonexistent"))
	if err != nil {
		t.Fatalf("isSameOrWithinDir: %v", err)
	}
	if !inside {
		t.Fatalf("expected ancestor os.SameFile check to detect %q as inside %q", filepath.Join(alias, "nested", "nonexistent"), realBase)
	}
}

func TestStageSnapshot_PrivateClosedRestoredSnapshotWithoutLock(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openStagingTestDB(t, srcDir)
	backend := NewMemoryBackend()
	if _, err := PublishSnapshot(ctx, d, srcDir, backend, "portable/p1", PublishOptions{SnapshotID: "snap-1"}); err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	if _, _, err := RestoreSnapshot(ctx, backend, "portable/p1", restoredDir); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	if _, err := os.Stat(filepath.Join(restoredDir, snapshotStageLockFileName)); !os.IsNotExist(err) {
		t.Fatalf("expected restored portable dir to have no LOCK file, stat err=%v", err)
	}

	// Without explicit PrivateClosed opt-in, missing LOCK must fail closed.
	if dir, cleanup, err := StageSnapshotDir(ctx, restoredDir, StageDirOptions{}); err == nil {
		cleanup()
		t.Fatalf("expected missing LOCK without PrivateClosed to fail, got dir=%q", dir)
	}

	// With explicit PrivateClosed opt-in, staging succeeds and copies index.db.
	staged, cleanup, err := StageSnapshotDir(ctx, restoredDir, StageDirOptions{PrivateClosed: true})
	if err != nil {
		t.Fatalf("StageSnapshotDir(PrivateClosed: true): %v", err)
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(staged, "index.db")); err != nil {
		t.Fatalf("expected index.db in staged portable snapshot: %v", err)
	}

	// Dirty PrivateClosed source with unrecovered WAL file must be rejected.
	walDir := filepath.Join(restoredDir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "000001.log"), []byte("unrecovered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, restoredDir, StageDirOptions{PrivateClosed: true}); err == nil {
		cleanup()
		t.Fatalf("expected dirty PrivateClosed dir with WAL file to fail, got dir=%q", dir)
	} else if !strings.Contains(err.Error(), "unrecovered WAL") {
		t.Fatalf("expected unrecovered WAL error, got %v", err)
	}
}

func TestStageSnapshot_RejectsRemoteBackedSource(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "remote-meta")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.db"), []byte("meta"), 0o600); err != nil {
		t.Fatal(err)
	}
	markerBytes, err := json.Marshal(localValidityMarker{
		SnapshotID: "snap-remote-1",
		RemoteSegments: []RemoteObjectRef{
			{Path: "value_vlog/value-l0-000001.log", ObjectKey: "segments/abc.log", Bytes: 128},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, validityMarkerFileName), markerBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, dir, StageDirOptions{PrivateClosed: true}); err == nil {
		cleanup()
		t.Fatalf("expected remote-backed source to be rejected, got dir=%q", staged)
	} else if !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected error directing caller to RestoreSnapshot, got %v", err)
	}

	// Corrupt/malformed validity marker must fail closed instead of assuming local.
	if err := os.WriteFile(filepath.Join(dir, validityMarkerFileName), []byte("{corrupt-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, dir, StageDirOptions{PrivateClosed: true}); err == nil {
		cleanup()
		t.Fatalf("expected corrupt validity marker to be rejected, got dir=%q", staged)
	} else if !strings.Contains(err.Error(), "validity marker") {
		t.Fatalf("expected validity marker error, got %v", err)
	}
}

func TestStageSnapshot_CleanupPreservesReplacedDecoyDir(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		Checkpoint:  func(context.Context) error { return d.Checkpoint() },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := staged
	if stageDirLockSupported {
		stageRootDir = filepath.Dir(staged)
	}
	movedOriginal := stageRootDir + ".orig"
	if err := os.Rename(stageRootDir, movedOriginal); err != nil {
		cleanup()
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(movedOriginal) }()

	decoyFile := filepath.Join(stageRootDir, "keep-decoy.txt")
	if err := os.MkdirAll(stageRootDir, 0o700); err != nil {
		cleanup()
		t.Fatal(err)
	}
	if err := os.WriteFile(decoyFile, []byte("precious"), 0o600); err != nil {
		cleanup()
		t.Fatal(err)
	}

	// cleanup() must NOT delete the replacement decoy directory.
	cleanup()
	got, err := os.ReadFile(decoyFile)
	if err != nil || string(got) != "precious" {
		t.Fatalf("decoy file disturbed by cleanup: got=(%q, %v), want (\"precious\", nil)", got, err)
	}
}

func TestStageSnapshot_SharedBudgetAcrossLiveRetries(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	payload := bytes.Repeat([]byte("b"), 100)
	if err := os.WriteFile(filepath.Join(srcDir, "index.db"), payload, 0o600); err != nil {
		t.Fatal(err)
	}
	// Total budget allows one copy (100 bytes) plus a little slack (150 bytes),
	// NOT a full second copy (200 bytes).
	budget := newStagingByteBudget(150)
	// First attempt mutates index.db right before post-walk verification so it
	// copies 100 bytes and then fails verification.
	err := populateSnapshotStageOnceWithHookAndSharedBudget(ctx, srcDir, dstDir, budget, func() {})
	if err != nil {
		t.Fatalf("unexpected initial copy error: %v", err)
	}
	if budget.used != 100 {
		t.Fatalf("budget.used = %d, want 100", budget.used)
	}
	if err := clearDirContents(dstDir); err != nil {
		t.Fatal(err)
	}
	// Second attempt sharing the same budget must fail with ErrStagingBudgetExceeded.
	if err := populateSnapshotStageOnceWithHookAndSharedBudget(ctx, srcDir, dstDir, budget, nil); !errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("expected ErrStagingBudgetExceeded on retry with exhausted shared budget, got %v", err)
	}
}

func TestStageSnapshot_SameProcessReadOnlyHandleWithoutCheckpoint(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "ro-db")
	rw := openStagingTestDB(t, dbDir)
	if err := rw.Checkpoint(); err != nil {
		_ = rw.Close()
		t.Fatal(err)
	}
	if err := rw.Close(); err != nil {
		t.Fatal(err)
	}

	roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dbDir)
	roOpts.ReadOnly = true
	ro, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("treedb.Open(ReadOnly): %v", err)
	}
	defer func() { _ = ro.Close() }()

	// StageSnapshotDir must succeed with Checkpoint == nil alongside an open
	// read-only handle in the same process.
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{})
	if err != nil {
		t.Fatalf("StageSnapshotDir(same-process ReadOnly, nil Checkpoint): %v", err)
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(staged, "index.db")); err != nil {
		t.Fatalf("expected index.db in staged RO snapshot: %v", err)
	}
}

func TestStageSnapshot_RejectsStagingInsideDBDir(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	if err := ValidateStagingRootAgainstDirs("", []string{dbDir}); err != nil {
		t.Fatalf("empty stagingRoot should be valid: %v", err)
	}
	otherDB := filepath.Join(t.TempDir(), "other-db")
	if err := ValidateStagingRootAgainstDirs(filepath.Join(otherDB, "nested"), []string{dbDir, otherDB}); err == nil {
		t.Fatal("expected ValidateStagingRootAgainstDirs to reject nested path under second dbDir")
	}

	// stagingRoot == dbDir must be rejected without running Checkpoint or creating temp dirs inside dbDir.
	before, err := os.ReadDir(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	checkpointCalled := false
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: dbDir,
		Checkpoint: func(context.Context) error {
			checkpointCalled = true
			return d.Checkpoint()
		},
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for stagingRoot == dbDir, got dir=%q", dir)
	}
	if checkpointCalled {
		t.Fatal("expected Checkpoint not to run when stagingRoot is rejected")
	}
	after, err := os.ReadDir(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("unexpected entries created in dbDir: before=%d after=%d", len(before), len(after))
	}

	// stagingRoot == <dbDir>/sub (non-existent) must be rejected without creating sub.
	nested := filepath.Join(dbDir, "staging-sub")
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: nested,
		Checkpoint:  func(context.Context) error { return d.Checkpoint() },
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for nested stagingRoot %q, got dir=%q", nested, dir)
	}
	if _, err := os.Stat(nested); !os.IsNotExist(err) {
		t.Fatalf("expected nested stagingRoot %q not created inside dbDir, stat err=%v", nested, err)
	}

	// Symlink resolving to dbDir (or beneath it) must also be rejected.
	symToDB := filepath.Join(t.TempDir(), "db-link")
	if err := os.Symlink(dbDir, symToDB); err != nil {
		t.Fatal(err)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: symToDB,
		Checkpoint:  func(context.Context) error { return d.Checkpoint() },
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for symlinked stagingRoot == dbDir, got dir=%q", dir)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: filepath.Join(symToDB, "sub"),
		Checkpoint:  func(context.Context) error { return d.Checkpoint() },
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for symlinked nested stagingRoot, got dir=%q", dir)
	}

	// Empty StagingRoot with OS temp dir pointing inside dbDir must also be rejected
	// without calling Checkpoint or creating any directory inside dbDir.
	tmpInDB := filepath.Join(dbDir, "tmp")
	t.Setenv("TMPDIR", tmpInDB)
	t.Setenv("TMP", tmpInDB)
	t.Setenv("TEMP", tmpInDB)
	if filepath.Clean(os.TempDir()) != filepath.Clean(tmpInDB) {
		t.Fatalf("os.TempDir() = %q, want %q", os.TempDir(), tmpInDB)
	}
	tmpCheckpointCalled := false
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		Checkpoint: func(context.Context) error {
			tmpCheckpointCalled = true
			return d.Checkpoint()
		},
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for TMPDIR inside dbDir with empty StagingRoot, got dir=%q", dir)
	}
	if tmpCheckpointCalled {
		t.Fatal("expected Checkpoint not to run when default TMPDIR is inside dbDir")
	}
	if _, err := os.Stat(tmpInDB); !os.IsNotExist(err) {
		t.Fatalf("expected TMPDIR %q not created inside dbDir, stat err=%v", tmpInDB, err)
	}
}

func writeStageOwnerMarker(t *testing.T, dir string) string {
	t.Helper()
	_, unlock, err := acquireStageDirLock(dir)
	if err != nil {
		t.Fatalf("acquireStageDirLock(%q): %v", dir, err)
	}
	unlock()
	raw, err := os.ReadFile(stageOwnerLockPath(dir))
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", stageOwnerLockPath(dir), err)
	}
	return string(raw)
}

func TestSweepStaleSnapshotStageDirs(t *testing.T) {
	if !stageDirLockSupported {
		t.Skip("stage directory locking unsupported on this platform")
	}

	// Empty stagingRoot is a safe no-op (must never touch OS temp dir).
	if removed, err := SweepStaleSnapshotStageDirs(""); err != nil || removed != 0 {
		t.Fatalf("SweepStaleSnapshotStageDirs(\"\") = (%d, %v), want (0, nil)", removed, err)
	}

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// Unrelated entries, prefixed regular file, and prefixed symlink must be preserved.
	unrelatedDir := filepath.Join(stagingRoot, "keep-dir")
	unrelatedFile := filepath.Join(stagingRoot, "keep.txt")
	prefixedFile := filepath.Join(stagingRoot, "treedb-snap-file")
	targetOutside := filepath.Join(t.TempDir(), "outside-dir")
	symlinkSnap := filepath.Join(stagingRoot, "treedb-snap-symlink")
	for _, d := range []string{unrelatedDir, targetOutside} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(unrelatedFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(prefixedFile, []byte("keep-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(targetOutside, symlinkSnap); err != nil {
		t.Fatal(err)
	}

	// (a) Actively locked marked dir must NOT be deleted.
	activeDir := filepath.Join(stagingRoot, "treedb-snap-active")
	if err := os.MkdirAll(activeDir, 0o700); err != nil {
		t.Fatal(err)
	}
	_, unlockActive, err := acquireStageDirLock(activeDir)
	if err != nil {
		t.Fatalf("acquireStageDirLock: %v", err)
	}
	defer unlockActive()
	if err := os.WriteFile(filepath.Join(activeDir, "index.db"), []byte("live"), 0o600); err != nil {
		t.Fatal(err)
	}

	// (b) Unlocked orphaned dirs with exact sibling owner marker MUST be deleted.
	orphaned1 := filepath.Join(stagingRoot, "treedb-snap-orphaned-1")
	orphaned2 := filepath.Join(stagingRoot, "treedb-snap-orphaned-2")
	for _, d := range []string{orphaned1, orphaned2} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		writeStageOwnerMarker(t, d)
	}
	if err := os.WriteFile(filepath.Join(orphaned1, "partial.log"), []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}

	// (c) Unlocked dir with UNMARKED sibling lock file must NOT be deleted.
	unmarkedLockDir := filepath.Join(stagingRoot, "treedb-snap-unmarked-lock")
	if err := os.MkdirAll(unmarkedLockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stageOwnerLockPath(unmarkedLockDir), []byte("other-owner\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// (d) Lock-less dir (even aged far into the past) must NEVER be deleted.
	oldTime := time.Now().Add(-24 * time.Hour)
	agedNoLock := filepath.Join(stagingRoot, "treedb-snap-aged-nolock")
	if err := os.MkdirAll(agedNoLock, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(agedNoLock, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	// Verify clearDirContents removes staged entries cleanly (owner lock is a sibling).
	tmpClear := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpClear, "index.db"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := clearDirContents(tmpClear); err != nil {
		t.Fatalf("clearDirContents: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tmpClear, "index.db")); !os.IsNotExist(err) {
		t.Fatalf("expected clearDirContents to remove index.db, err=%v", err)
	}

	// Holding exclusive staging root lock causes sweeper to skip cleanly.
	releaseRootEx, acquired, err := acquireStagingRootLock(context.Background(), stagingRoot, true)
	if err != nil || !acquired {
		t.Fatalf("acquireStagingRootLock(exclusive): acquired=%t err=%v", acquired, err)
	}
	if removed, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil || removed != 0 {
		releaseRootEx()
		t.Fatalf("expected sweeper skip while root lock held, got (%d, %v)", removed, err)
	}
	releaseRootEx()
	if _, err := os.Stat(orphaned1); err != nil {
		t.Fatalf("expected sweeper to skip while exclusive root lock is held, err=%v", err)
	}

	// Now sweep with free root lock.
	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
	}
	if removed != 2 {
		t.Fatalf("SweepStaleSnapshotStageDirs removed = %d, want 2", removed)
	}

	for _, kept := range []string{unrelatedDir, unrelatedFile, prefixedFile, targetOutside, symlinkSnap, activeDir, unmarkedLockDir, agedNoLock} {
		if _, err := os.Lstat(kept); err != nil {
			t.Fatalf("expected %q preserved, lstat err=%v", kept, err)
		}
	}
	for _, gone := range []string{orphaned1, orphaned2} {
		if _, err := os.Stat(gone); !os.IsNotExist(err) {
			t.Fatalf("expected marked unlocked orphaned dir %q removed, stat err=%v", gone, err)
		}
	}

	// (e) Explicit os.TempDir() (direct, symlinked, or relative TMPDIR) must NOT be swept.
	tmpRoot := filepath.Join(t.TempDir(), "fake-os-tmp")
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	victim := filepath.Join(tmpRoot, "treedb-snap-other-proc")
	if err := os.MkdirAll(victim, 0o700); err != nil {
		t.Fatal(err)
	}
	writeStageOwnerMarker(t, victim)
	symToTmp := filepath.Join(t.TempDir(), "tmp-symlink")
	if err := os.Symlink(tmpRoot, symToTmp); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", tmpRoot)
	t.Setenv("TMP", tmpRoot)
	t.Setenv("TEMP", tmpRoot)
	if removed, err := SweepStaleSnapshotStageDirs(tmpRoot); err != nil || removed != 0 {
		t.Fatalf("SweepStaleSnapshotStageDirs(tmpRoot) = (%d, %v), want (0, nil)", removed, err)
	}
	if removed, err := SweepStaleSnapshotStageDirs(symToTmp); err != nil || removed != 0 {
		t.Fatalf("SweepStaleSnapshotStageDirs(symToTmp) = (%d, %v), want (0, nil)", removed, err)
	}

	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relTmp, err := filepath.Rel(origWD, tmpRoot)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", relTmp)
	t.Setenv("TMP", relTmp)
	t.Setenv("TEMP", relTmp)
	if removed, err := SweepStaleSnapshotStageDirs(tmpRoot); err != nil || removed != 0 {
		t.Fatalf("SweepStaleSnapshotStageDirs(relTmp) = (%d, %v), want (0, nil)", removed, err)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("expected os.TempDir() entry preserved across direct/symlink/relative TMPDIR checks, err=%v", err)
	}

	// Trailing-space TMPDIR must not be trimmed when comparing against os.TempDir().
	spaceBase := t.TempDir()
	trimmedSibling := filepath.Join(spaceBase, "tmp-space")
	trailingSpaceTmp := trimmedSibling + " "
	for _, d := range []string{trimmedSibling, trailingSpaceTmp} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	spaceVictim := filepath.Join(trailingSpaceTmp, "treedb-snap-space-victim")
	if err := os.MkdirAll(spaceVictim, 0o700); err != nil {
		t.Fatal(err)
	}
	writeStageOwnerMarker(t, spaceVictim)
	spaceSym := filepath.Join(t.TempDir(), "space-tmp-link")
	if err := os.Symlink(trailingSpaceTmp, spaceSym); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", trailingSpaceTmp)
	t.Setenv("TMP", trailingSpaceTmp)
	t.Setenv("TEMP", trailingSpaceTmp)
	if removed, err := SweepStaleSnapshotStageDirs(spaceSym); err != nil || removed != 0 {
		t.Fatalf("expected trailing-space TMPDIR symlink alias not swept, got (%d, %v)", removed, err)
	}
	if _, err := os.Stat(spaceVictim); err != nil {
		t.Fatalf("expected victim inside trailing-space TMPDIR preserved, err=%v", err)
	}
}

func TestStageSnapshot_RelativeDBDirWithAbsoluteDisjointStagingRoot(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relDBDir, err := filepath.Rel(origWD, dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.IsAbs(relDBDir) {
		t.Skipf("cannot construct relative path from %q to %q", origWD, dbDir)
	}

	// Disjoint absolute stagingRoot must succeed with relative dbDir.
	staged, cleanup, err := StageSnapshotDir(ctx, relDBDir, StageDirOptions{
		StagingRoot: stagingRoot,
		Checkpoint:  func(context.Context) error { return d.Checkpoint() },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(relDBDir=%q, absStagingRoot=%q): %v", relDBDir, stagingRoot, err)
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(staged, "index.db")); err != nil {
		t.Fatalf("expected index.db in staged snapshot: %v", err)
	}

	// Nested absolute stagingRoot inside relative dbDir must still be rejected.
	if err := ValidateStagingRootAgainstDirs(filepath.Join(dbDir, "nested"), []string{relDBDir}); err == nil {
		t.Fatal("expected ValidateStagingRootAgainstDirs to reject nested absolute path inside relative dbDir")
	}
}

func TestStageSnapshot_RootLockSharedWaitHonorsContext(t *testing.T) {
	if !stageDirLockSupported {
		t.Skip("stage directory locking unsupported on this platform")
	}
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	releaseEx, acquired, err := acquireStagingRootLock(context.Background(), stagingRoot, true)
	if err != nil || !acquired {
		t.Fatalf("acquireStagingRootLock(exclusive): acquired=%t err=%v", acquired, err)
	}

	waitCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	releaseSh, _, err := acquireStagingRootLock(waitCtx, stagingRoot, false)
	if err == nil {
		releaseSh()
		releaseEx()
		t.Fatal("expected shared root lock acquisition to fail on context timeout while exclusive lock is held")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		releaseEx()
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		releaseEx()
		t.Fatalf("shared root lock wait ignored ctx deadline (elapsed=%v)", elapsed)
	}

	// Releasing exclusive lock asynchronously lets a waiting LOCK_SH proceed promptly.
	done := make(chan error, 1)
	go func() {
		rel, _, shErr := acquireStagingRootLock(context.Background(), stagingRoot, false)
		if rel != nil {
			rel()
		}
		done <- shErr
	}()
	time.Sleep(15 * time.Millisecond)
	releaseEx()
	select {
	case shErr := <-done:
		if shErr != nil {
			t.Fatalf("expected waiting LOCK_SH to succeed after exclusive release, got %v", shErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for LOCK_SH after exclusive lock release")
	}
}

func TestSweepStaleSnapshotStageDirs_PreservesLockOnPayloadRemovalError(t *testing.T) {
	if !stageDirLockSupported {
		t.Skip("stage directory locking unsupported on this platform")
	}
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink as root")
	}
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	staleDir := filepath.Join(stagingRoot, "treedb-snap-partial-rm")
	roSub := filepath.Join(staleDir, "ro-sub")
	if err := os.MkdirAll(roSub, 0o700); err != nil {
		t.Fatal(err)
	}
	lockPath := stageOwnerLockPath(staleDir)
	wantMarker := writeStageOwnerMarker(t, staleDir)
	if err := os.WriteFile(filepath.Join(roSub, "payload.log"), []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roSub, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(roSub, 0o700)
	})

	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err == nil {
		t.Fatalf("expected sweep error when payload directory is read-only (removed=%d)", removed)
	}
	if removed != 0 {
		t.Fatalf("expected removed=0 when payload removal failed, got %d", removed)
	}
	gotMarker, readErr := os.ReadFile(lockPath)
	if readErr != nil || string(gotMarker) != wantMarker {
		t.Fatalf("expected LOCK owner marker preserved after failed payload cleanup, got (%q, %v), want %q", gotMarker, readErr, wantMarker)
	}

	// Restore permissions and confirm the next sweep reclaims the directory.
	if err := os.Chmod(roSub, 0o700); err != nil {
		t.Fatal(err)
	}
	removed, err = SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil || removed != 1 {
		t.Fatalf("expected retry sweep to remove directory (1, nil), got (%d, %v)", removed, err)
	}
	if _, statErr := os.Stat(staleDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected staleDir removed on retry sweep, stat err=%v", statErr)
	}
}

func TestSweepStaleSnapshotStageDirs_PreservesReplacementDirWithStaleMarker(t *testing.T) {
	if !stageDirLockSupported {
		t.Skip("stage directory locking unsupported on this platform")
	}
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// Simulate an orphaned marked lock outliving its original directory, after
	// which a brand-new directory is created at the exact same pathname.
	reusedPath := filepath.Join(stagingRoot, "treedb-snap-reused")
	if err := os.MkdirAll(reusedPath, 0o700); err != nil {
		t.Fatal(err)
	}
	_, unlockOrig, err := acquireStageDirLock(reusedPath)
	if err != nil {
		t.Fatalf("acquireStageDirLock: %v", err)
	}
	unlockOrig()
	if err := os.RemoveAll(reusedPath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(reusedPath, 0o700); err != nil {
		t.Fatal(err)
	}
	keepFile := filepath.Join(reusedPath, "precious.txt")
	if err := os.WriteFile(keepFile, []byte("do-not-delete"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Directly simulate inode reuse: sibling lock matches exact current dev:ino
	// of each directory below, but per-stage nonce proof is missing, wrong, or symlinked.
	const staleNonce = "0123456789abcdef0123456789abcdef"
	const wrongNonce = "fedcba9876543210fedcba9876543210"
	makeInodeReuseCase := func(name string) string {
		d := filepath.Join(stagingRoot, name)
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		info, err := os.Lstat(d)
		if err != nil {
			t.Fatal(err)
		}
		marker, ok := formatStageOwnerMarker(info, staleNonce)
		if !ok {
			t.Fatalf("formatStageOwnerMarker(%q) failed", d)
		}
		if err := os.WriteFile(stageOwnerLockPath(d), []byte(marker), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "keep.txt"), []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		return d
	}
	missingNonceDir := makeInodeReuseCase("treedb-snap-same-ino-missing-nonce")
	mismatchNonceDir := makeInodeReuseCase("treedb-snap-same-ino-wrong-nonce")
	if err := os.WriteFile(filepath.Join(mismatchNonceDir, stageNonceFileName), []byte(wrongNonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkNonceDir := makeInodeReuseCase("treedb-snap-same-ino-symlink-nonce")
	nonceTarget := filepath.Join(symlinkNonceDir, "real-nonce")
	if err := os.WriteFile(nonceTarget, []byte(staleNonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(nonceTarget, filepath.Join(symlinkNonceDir, stageNonceFileName)); err != nil {
		t.Fatal(err)
	}

	// Also verify legacy markers without nonce (bare and dev:ino-only) are rejected.
	legacyBareDir := filepath.Join(stagingRoot, "treedb-snap-legacy-bare")
	if err := os.MkdirAll(legacyBareDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stageOwnerLockPath(legacyBareDir), []byte(stageOwnerMarkerPrefix), 0o600); err != nil {
		t.Fatal(err)
	}
	legacyDevInoDir := filepath.Join(stagingRoot, "treedb-snap-legacy-devino")
	if err := os.MkdirAll(legacyDevInoDir, 0o700); err != nil {
		t.Fatal(err)
	}
	devInoInfo, err := os.Lstat(legacyDevInoDir)
	if err != nil {
		t.Fatal(err)
	}
	devInoHeader, ok := formatStageOwnerMarkerHeader(devInoInfo)
	if !ok {
		t.Fatal("formatStageOwnerMarkerHeader failed")
	}
	if err := os.WriteFile(stageOwnerLockPath(legacyDevInoDir), []byte(strings.TrimSuffix(devInoHeader, "nonce=")), 0o600); err != nil {
		t.Fatal(err)
	}

	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
	}
	if removed != 0 {
		t.Fatalf("expected removed=0 for replacement, inode-reuse, and legacy-marked dirs, got %d", removed)
	}
	got, readErr := os.ReadFile(keepFile)
	if readErr != nil || string(got) != "do-not-delete" {
		t.Fatalf("replacement dir content disturbed: got=(%q, %v), want (\"do-not-delete\", nil)", got, readErr)
	}
	for _, kept := range []string{missingNonceDir, mismatchNonceDir, symlinkNonceDir, legacyBareDir, legacyDevInoDir} {
		if _, statErr := os.Stat(kept); statErr != nil {
			t.Fatalf("expected %q preserved, stat err=%v", kept, statErr)
		}
	}
}

func TestStageSnapshot_RejectsClosedEncryptedStore(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "enc-db")
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = byte(0x55 ^ i)
	}
	kr, err := crypto.NewSingleKeyRing(1, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dbDir)
	opts.EncryptionKeyRing = kr
	opts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(encrypted): %v", err)
	}
	if err := d.SetSync([]byte("secret-key"), bytes.Repeat([]byte("encrypted-payload-"), 32)); err != nil {
		_ = d.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{StagingRoot: stagingRoot})
	if err == nil {
		cleanup()
		t.Fatalf("expected closed encrypted store staging to fail closed, got dir=%q", staged)
	}
	if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected wrapped crypto.ErrMissingKeyRing, got %v", err)
	}
	if !strings.Contains(err.Error(), "encrypted") {
		t.Fatalf("expected error mentioning encrypted snapshots, got %v", err)
	}
	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot leaked stage artifact %q after rejecting closed encrypted store", entry.Name())
		}
	}
}

func TestStageSnapshot_SkipsLocksWhenExplicitRootIsOSTempDir(t *testing.T) {
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	fakeTmp := filepath.Join(t.TempDir(), "os-tmp")
	if err := os.MkdirAll(fakeTmp, 0o700); err != nil {
		t.Fatal(err)
	}
	symTmp := filepath.Join(t.TempDir(), "os-tmp-link")
	if err := os.Symlink(fakeTmp, symTmp); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", fakeTmp)
	t.Setenv("TMP", fakeTmp)
	t.Setenv("TEMP", fakeTmp)

	for _, tc := range []struct {
		name string
		root string
	}{
		{name: "direct_os_temp_dir", root: fakeTmp},
		{name: "symlink_to_os_temp_dir", root: symTmp},
	} {
		t.Run(tc.name, func(t *testing.T) {
			staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
				StagingRoot: tc.root,
				Checkpoint:  func(context.Context) error { return d.Checkpoint() },
			})
			if err != nil {
				t.Fatalf("StageSnapshotDir(%q): %v", tc.root, err)
			}
			defer cleanup()

			parentInfo, pErr := os.Stat(filepath.Dir(staged))
			tmpInfo, tErr := os.Stat(fakeTmp)
			if pErr != nil || tErr != nil || !os.SameFile(parentInfo, tmpInfo) {
				t.Fatalf("staged dir %q not created inside fakeTmp %q (pErr=%v tErr=%v)", staged, fakeTmp, pErr, tErr)
			}
			rootLock := filepath.Join(fakeTmp, stagingRootLockFileName)
			if _, err := os.Lstat(rootLock); !os.IsNotExist(err) {
				t.Fatalf("expected no staging root lock %q when explicit root resolves to os.TempDir(), stat err=%v", rootLock, err)
			}
			if _, err := os.Lstat(stageOwnerLockPath(staged)); !os.IsNotExist(err) {
				t.Fatalf("expected no sibling owner lock %q when explicit root resolves to os.TempDir(), stat err=%v", stageOwnerLockPath(staged), err)
			}
		})
	}
}
