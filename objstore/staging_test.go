package objstore

import (
	"bytes"
	"context"
	"crypto/cipher"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/engine/db"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/lockfile"
	"treedb.dev/internal/rootpublication"
)

type checkpointHookDB struct {
	dir        string
	dirInfo    os.FileInfo
	checkpoint func() error
}

func (c checkpointHookDB) Dir() string       { return c.dir }
func (c checkpointHookDB) Checkpoint() error { return c.checkpoint() }
func (c checkpointHookDB) DirInfo() os.FileInfo {
	if c.dirInfo != nil {
		return c.dirInfo
	}
	if c.dir == "" {
		return nil
	}
	info, err := os.Stat(c.dir)
	if err != nil {
		return nil
	}
	return info
}

func requireSnapshotStagingSupported(t testing.TB) {
	t.Helper()
	if err := checkDurableRootSnapshotRebindSupported(); err != nil {
		t.Skipf("snapshot staging requires durable-root snapshot rebind: %v", err)
	}
	if err := checkSnapshotStagingPlatformSupported(); err != nil {
		t.Skipf("snapshot staging unsupported on this platform: %v", err)
	}
}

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
	requireSnapshotStagingSupported(t)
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
		LiveDB: d,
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
	requireSnapshotStagingSupported(t)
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
		LiveDB: checkpointHookDB{
			dir: d.Dir(),
			checkpoint: func() error {
				checkpointCalled = true
				return d.Checkpoint()
			},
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
		LiveDB:      d,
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
	streamDstRoot, err := os.OpenRoot(streamDst)
	if err != nil {
		t.Fatal(err)
	}
	defer streamDstRoot.Close()
	if _, err := copyFileWithDigestInRoot(ctx, streamSrc, "index.db", streamDstRoot, buf, budget); !errors.Is(err, ErrStagingBudgetExceeded) {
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
		LiveDB: checkpointHookDB{dir: d.Dir(), checkpoint: func() error { return sentinel }},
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
	requireSnapshotStagingSupported(t)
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
	// Verify the returned copy is rebound and directly openable without touching dbDir.
	roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, staged)
	roOpts.ReadOnly = true
	ro, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("treedb.Open(staged closed snapshot): %v", err)
	}
	defer func() { _ = ro.Close() }()
	got, err := ro.Get([]byte("seed"))
	if err != nil {
		t.Fatalf("ro.Get(seed) on staged closed snapshot: %v", err)
	}
	want := bytes.Repeat([]byte("staging-"), 32)
	if !bytes.Equal(got, want) {
		t.Fatalf("staged closed snapshot value mismatch: got len=%d want len=%d", len(got), len(want))
	}
}

func TestStageSnapshot_LiveLockedDBRequiresCheckpoint(t *testing.T) {
	requireSnapshotStagingSupported(t)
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
	requireSnapshotStagingSupported(t)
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

func TestStageSnapshot_RequiresIndexDB(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	// Source contains metadata files (e.g., durability profile), but no index.db.
	if err := os.WriteFile(filepath.Join(srcDir, "manifest.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := populateSnapshotStageOnce(ctx, srcDir, dstDir); err == nil || !strings.Contains(err.Error(), "index.db") {
		t.Fatalf("expected missing index.db error, got: %v", err)
	}
}

func TestStageSnapshot_RejectsUnfinishedIndexSwap(t *testing.T) {
	requireSnapshotStagingSupported(t)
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
		LiveDB: d,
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

	// Simulate a bind mount of a database descendant directory at a disjoint path:
	// neither baseDir nor its identity appears in target's ancestor chain, only
	// the descendant directory value_vlog shares identity with disjointMount.
	dbBase := filepath.Join(t.TempDir(), "db-root")
	descDir := filepath.Join(dbBase, "value_vlog")
	disjointMount := filepath.Join(t.TempDir(), "disjoint-mount")
	for _, d := range []string{descDir, disjointMount} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	descInfo, err := os.Stat(descDir)
	if err != nil {
		t.Fatal(err)
	}
	mountInfo, err := os.Stat(disjointMount)
	if err != nil {
		t.Fatal(err)
	}
	origSameFile := sameFileFunc
	sameFileFunc = func(a, b os.FileInfo) bool {
		if (origSameFile(a, descInfo) && origSameFile(b, mountInfo)) || (origSameFile(a, mountInfo) && origSameFile(b, descInfo)) {
			return true
		}
		return origSameFile(a, b)
	}
	t.Cleanup(func() { sameFileFunc = origSameFile })
	if err := ValidateStagingRootAgainstDirs(filepath.Join(disjointMount, "sub"), []string{dbBase}); err == nil {
		t.Fatalf("expected ValidateStagingRootAgainstDirs to reject staging root aliasing DB descendant %q", descDir)
	}
}

func TestStageSnapshot_PrivateClosedRestoredSnapshotWithoutLock(t *testing.T) {
	requireSnapshotStagingSupported(t)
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
	requireSnapshotStagingSupported(t)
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

func TestStageSnapshot_PrivateClosedRejectsCorruptIndex(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "corrupt-portable")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.db"), []byte("not-a-valid-index"), 0o600); err != nil {
		t.Fatal(err)
	}
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, dir, StageDirOptions{
		StagingRoot:   stagingRoot,
		PrivateClosed: true,
	}); err == nil {
		cleanup()
		t.Fatalf("expected lockless PrivateClosed store with corrupt index.db to fail verification, got dir=%q", staged)
	} else if !strings.Contains(err.Error(), "verify private closed snapshot") {
		t.Fatalf("expected private closed verification error, got %v", err)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot leaked %q after corrupt PrivateClosed verification failure", entry.Name())
		}
	}
}

func TestStageSnapshot_PrivateClosedRebindBudget(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openStagingTestDB(t, srcDir)
	backend := NewMemoryBackend()
	if _, err := PublishSnapshot(ctx, d, srcDir, backend, "portable/rebind-budget", PublishOptions{SnapshotID: "snap-rb-1"}); err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	if _, _, err := RestoreSnapshot(ctx, backend, "portable/rebind-budget", restoredDir); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}

	// Calculate total initial copy bytes (matching walkSnapshotFiles) and index.db size.
	var copyTotal int64
	if err := filepath.WalkDir(restoredDir, func(p string, entry fs.DirEntry, wErr error) error {
		if wErr != nil || entry.IsDir() {
			return wErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		copyTotal += info.Size()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	idxInfo, err := os.Stat(filepath.Join(restoredDir, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	// Initial copy fits comfortably, but durable-root rebind (second index.db
	// copy + margin) pushes past MaxBytes and must fail cleanly without leaking.
	maxBytes := copyTotal + idxInfo.Size()/2
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, restoredDir, StageDirOptions{
		StagingRoot:   stagingRoot,
		PrivateClosed: true,
		MaxBytes:      maxBytes,
	}); err == nil {
		cleanup()
		t.Fatalf("expected ErrStagingBudgetExceeded when rebind exceeds MaxBytes (%d), got dir=%q", maxBytes, staged)
	} else if !errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("expected ErrStagingBudgetExceeded, got %v", err)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot leaked %q after rebind budget overflow", entry.Name())
		}
	}
}

func TestStageSnapshot_LiveFallbackVerificationAndEncryptedVerifier(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()

	// (a) Live locked source with corrupt/truncated index.db must fail verification.
	corruptDir := filepath.Join(t.TempDir(), "live-corrupt")
	if err := os.MkdirAll(corruptDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corruptDir, "index.db"), []byte("corrupt-index"), 0o600); err != nil {
		t.Fatal(err)
	}
	lk, err := lockfile.Acquire(filepath.Join(corruptDir, snapshotStageLockFileName))
	if err != nil {
		t.Fatal(err)
	}
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		_ = lk.Close()
		t.Fatal(err)
	}
	staged, cleanup, err := StageSnapshotDir(ctx, corruptDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      checkpointHookDB{dir: corruptDir, checkpoint: func() error { return nil }},
	})
	_ = lk.Close()
	if err == nil {
		cleanup()
		t.Fatalf("expected live fallback with corrupt index.db to fail verification, got dir=%q", staged)
	}
	if !strings.Contains(err.Error(), "verify live snapshot") {
		t.Fatalf("expected verify live snapshot error, got %v", err)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot leaked %q after corrupt live verification failure", entry.Name())
		}
	}

	// (b) Live encrypted store: without VerifySnapshot it fails closed on
	// crypto.ErrMissingKeyRing; with VerifySnapshot using the key ring it succeeds.
	encDir := filepath.Join(t.TempDir(), "live-enc")
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = byte(0x66 ^ i)
	}
	kr, err := crypto.NewSingleKeyRing(1, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}
	encOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
	encOpts.EncryptionKeyRing = kr
	encOpts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(encOpts)
	if err != nil {
		t.Fatalf("treedb.Open(encrypted): %v", err)
	}
	defer func() { _ = d.Close() }()
	wantVal := bytes.Repeat([]byte("live-secret-"), 32)
	if err := d.SetSync([]byte("secret-key"), wantVal); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	if badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	}); err == nil {
		badCleanup()
		t.Fatalf("expected live encrypted store without VerifySnapshot to fail closed, got dir=%q", badDir)
	} else if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected wrapped crypto.ErrMissingKeyRing, got %v", err)
	}

	verified := false
	okDir, okCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		VerifySnapshot: func(_ context.Context, stageDir string) error {
			roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, stageDir)
			roOpts.ReadOnly = true
			roOpts.EncryptionKeyRing = kr
			ro, openErr := treedb.Open(roOpts)
			if openErr != nil {
				return openErr
			}
			defer func() { _ = ro.Close() }()
			got, getErr := ro.Get([]byte("secret-key"))
			if getErr != nil {
				return getErr
			}
			if !bytes.Equal(got, wantVal) {
				return errors.New("unexpected decrypted value in staged copy")
			}
			verified = true
			return nil
		},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(live encrypted with VerifySnapshot): %v", err)
	}
	defer okCleanup()
	if !verified {
		t.Fatal("expected VerifySnapshot callback to execute")
	}
	if _, err := os.Stat(filepath.Join(okDir, "index.db")); err != nil {
		t.Fatalf("expected index.db in verified encrypted stage: %v", err)
	}
}

func TestStageSnapshot_LivePermanentVerifySnapshotErrorNotRetried(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "live-perm-err")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	var copyTotal int64
	if err := filepath.WalkDir(dbDir, func(p string, entry fs.DirEntry, wErr error) error {
		if wErr != nil || entry.IsDir() {
			return wErr
		}
		if entry.Name() == snapshotStageLockFileName || entry.Name() == "INIT.LOCK" {
			return nil
		}
		rel, err := filepath.Rel(dbDir, p)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		copyTotal += info.Size()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	idxInfo, err := os.Stat(filepath.Join(dbDir, "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	// Budget allows exactly one copy + rebind; a second attempt would hit ErrStagingBudgetExceeded.
	oneAttemptBudget := copyTotal + idxInfo.Size() + (4 << 10) + 1024
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("deterministic verifier failure")
	wrappedSentinel := errors.Join(sentinel, os.ErrNotExist)
	calls := 0
	dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		MaxBytes:    oneAttemptBudget,
		LiveDB:      d,
		VerifySnapshot: func(context.Context, string) error {
			calls++
			return wrappedSentinel
		},
	})
	if err == nil {
		cleanup()
		t.Fatalf("expected permanent VerifySnapshot error, got dir=%q", dir)
	}
	if calls != 1 {
		t.Fatalf("VerifySnapshot called %d times, want 1", calls)
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected original sentinel error preserved (not ErrStagingBudgetExceeded), got %v", err)
	}
	if errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("permanent VerifySnapshot error was masked by ErrStagingBudgetExceeded: %v", err)
	}
}

func TestStageSnapshot_RelativeTMPDIRReturnsAbsoluteAndCleansUpAfterChdir(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	tmpAbs := filepath.Join(base, "rel-tmp")
	if err := os.MkdirAll(tmpAbs, 0o700); err != nil {
		t.Fatal(err)
	}
	otherWD := filepath.Join(base, "other-wd")
	if err := os.MkdirAll(otherWD, 0o700); err != nil {
		t.Fatal(err)
	}
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(base); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	relTmp := "." + string(filepath.Separator) + "rel-tmp"
	t.Setenv("TMPDIR", relTmp)
	t.Setenv("TMP", relTmp)
	t.Setenv("TEMP", relTmp)

	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB: d,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(relative TMPDIR=%q): %v", relTmp, err)
	}
	if !filepath.IsAbs(staged) {
		cleanup()
		t.Fatalf("expected absolute staged path for relative TMPDIR, got %q", staged)
	}
	parentInfo, pErr := os.Stat(filepath.Dir(staged))
	tmpInfo, tErr := os.Stat(tmpAbs)
	if pErr != nil || tErr != nil || !os.SameFile(parentInfo, tmpInfo) {
		cleanup()
		t.Fatalf("staged dir %q not created inside resolved TMPDIR %q (pErr=%v tErr=%v)", staged, tmpAbs, pErr, tErr)
	}
	if err := os.Chdir(otherWD); err != nil {
		cleanup()
		t.Fatal(err)
	}
	cleanup()
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatalf("expected staged dir %q removed after chdir, stat err=%v", staged, err)
	}
}

func TestStageSnapshot_CleanupPreservesReplacedDecoyDir(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	var cleanupErrs []error
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		OnCleanupError: func(e error) {
			cleanupErrs = append(cleanupErrs, e)
		},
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

	// cleanup() must NOT delete the replacement decoy directory or owner lock,
	// MUST report the mismatch via OnCleanupError, and MUST stay retryable.
	cleanup()
	got, err := os.ReadFile(decoyFile)
	if err != nil || string(got) != "precious" {
		t.Fatalf("decoy file disturbed by cleanup: got=(%q, %v), want (\"precious\", nil)", got, err)
	}
	if len(cleanupErrs) != 1 || !strings.Contains(cleanupErrs[0].Error(), "changed; skipped removal") {
		t.Fatalf("expected OnCleanupError to report replaced stage dir, got %v", cleanupErrs)
	}
	if stageDirLockSupported {
		if _, statErr := os.Lstat(stageOwnerLockPath(stageRootDir)); statErr != nil {
			t.Fatalf("expected owner lock preserved when replaced stage dir skipped, statErr=%v", statErr)
		}
	}

	// Moving the decoy aside and restoring the original stage dir lets retry
	// cleanup finish cleanly.
	decoyMoved := stageRootDir + ".decoy"
	if err := os.Rename(stageRootDir, decoyMoved); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(decoyMoved) }()
	if err := os.Rename(movedOriginal, stageRootDir); err != nil {
		t.Fatal(err)
	}
	cleanup()
	if len(cleanupErrs) != 1 {
		t.Fatalf("expected retry cleanup after restoring original stage to succeed without extra errors, got %v", cleanupErrs)
	}
	if _, statErr := os.Lstat(stageRootDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected restored original stage dir removed on retry, statErr=%v", statErr)
	}
	if stageDirLockSupported {
		if _, statErr := os.Lstat(stageOwnerLockPath(stageRootDir)); !os.IsNotExist(statErr) {
			t.Fatalf("expected owner lock removed on retry, statErr=%v", statErr)
		}
	}
}

func TestStageSnapshot_SharedBudgetAcrossLiveRetries(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "live-budget-retry-db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// Measure the exact copied bytes of one staging pass.
	baselineDir, baselineCleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err != nil {
		t.Fatalf("baseline StageSnapshotDir: %v", err)
	}
	var oneAttemptBytes int64
	if err := filepath.WalkDir(baselineDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil || entry.IsDir() {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		oneAttemptBytes += info.Size()
		return nil
	}); err != nil {
		baselineCleanup()
		t.Fatal(err)
	}
	baselineCleanup()
	if oneAttemptBytes <= 0 {
		t.Fatalf("expected positive oneAttemptBytes, got %d", oneAttemptBytes)
	}

	// Budget permits one full attempt (plus slack) but NOT a second full attempt.
	// Wait: also include slack for durable-root rebind? Attempt 0 fails post-walk
	// BEFORE verifyPrivateStagedCopy runs, so rebind never consumes budget on attempt 0.
	maxBytes := oneAttemptBytes + oneAttemptBytes/2
	swapArtifact := filepath.Join(dbDir, "index.db.new.ready")
	t.Cleanup(func() { _ = os.Remove(swapArtifact) })

	var attempts int
	origHook := liveSnapshotStageAttemptHook
	liveSnapshotStageAttemptHook = func(attempt int) func() {
		attempts = attempt + 1
		if attempt == 0 {
			return func() {
				// Inject an unfinished swap artifact AFTER attempt 0 has copied
				// all files so post-walk verification fails and triggers retry.
				if err := os.WriteFile(swapArtifact, []byte("swap"), 0o600); err != nil {
					t.Errorf("write swap artifact: %v", err)
				}
			}
		}
		// Remove the artifact before attempt 1 so attempt 1 enters the copy
		// preflight and fails specifically with ErrStagingBudgetExceeded.
		_ = os.Remove(swapArtifact)
		return nil
	}
	t.Cleanup(func() { liveSnapshotStageAttemptHook = origHook })

	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		MaxBytes:    maxBytes,
	}); !errors.Is(err, ErrStagingBudgetExceeded) {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected ErrStagingBudgetExceeded across live retries, got dir=%q err=%v", dir, err)
	}
	if attempts != 2 {
		t.Fatalf("expected 2 live retry attempts, got %d", attempts)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() == stagingRootLockFileName {
			continue
		}
		t.Fatalf("expected stagingRoot clean after budget exhaustion, got entry %q", entry.Name())
	}
}

func TestStageSnapshot_VerifySnapshotCancelsCtxReturningNil(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dbDir := filepath.Join(t.TempDir(), "verify-cancel-db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	called := false
	dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		VerifySnapshot: func(context.Context, string) error {
			called = true
			cancel()
			return nil
		},
	})
	if !called {
		if cleanup != nil {
			cleanup()
		}
		t.Fatal("expected VerifySnapshot to be called")
	}
	if !errors.Is(err, context.Canceled) {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected context.Canceled when VerifySnapshot cancels ctx and returns nil, got dir=%q err=%v", dir, err)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() == stagingRootLockFileName {
			continue
		}
		t.Fatalf("expected stagingRoot clean after canceled VerifySnapshot, got entry %q", entry.Name())
	}
}

func TestStageSnapshot_SameProcessReadOnlyHandleWithoutCheckpoint(t *testing.T) {
	requireSnapshotStagingSupported(t)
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

	// StageSnapshotDir must succeed with LiveDB == nil alongside an open
	// read-only handle in the same process.
	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{})
	if err != nil {
		t.Fatalf("StageSnapshotDir(same-process ReadOnly, nil LiveDB): %v", err)
	}
	defer cleanup()
	if _, err := os.Stat(filepath.Join(staged, "index.db")); err != nil {
		t.Fatalf("expected index.db in staged RO snapshot: %v", err)
	}
}

func TestStageSnapshot_RejectsStagingInsideDBDir(t *testing.T) {
	requireSnapshotStagingSupported(t)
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
		LiveDB: checkpointHookDB{
			dir: d.Dir(),
			checkpoint: func() error {
				checkpointCalled = true
				return d.Checkpoint()
			},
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
		LiveDB:      d,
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
		LiveDB:      d,
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for symlinked stagingRoot == dbDir, got dir=%q", dir)
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: filepath.Join(symToDB, "sub"),
		LiveDB:      d,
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
		LiveDB: checkpointHookDB{
			dir: d.Dir(),
			checkpoint: func() error {
				tmpCheckpointCalled = true
				return d.Checkpoint()
			},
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

func TestStageSnapshot_RelativeDBDirWithAbsoluteDisjointStagingRoot(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	t.Chdir(base)
	relDBDir, err := filepath.Rel(base, dbDir)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.IsAbs(relDBDir) {
		t.Skipf("cannot construct relative path from %q to %q", base, dbDir)
	}

	// Disjoint absolute stagingRoot must succeed with relative dbDir.
	staged, cleanup, err := StageSnapshotDir(ctx, relDBDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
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

func TestStageSnapshot_RejectsClosedEncryptedStore(t *testing.T) {
	requireSnapshotStagingSupported(t)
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
	requireSnapshotStagingSupported(t)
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
				LiveDB:      d,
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

func TestStageSnapshot_LiveDBDirMismatchRejected(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	dirA := filepath.Join(t.TempDir(), "db-a")
	dirB := filepath.Join(t.TempDir(), "db-b")
	dbA := openStagingTestDB(t, dirA)
	defer func() { _ = dbA.Close() }()
	dbB := openStagingTestDB(t, dirB)
	defer func() { _ = dbB.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	calledB := false
	if dir, cleanup, err := StageSnapshotDir(ctx, dirA, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB: checkpointHookDB{
			dir: dbB.Dir(),
			checkpoint: func() error {
				calledB = true
				return dbB.Checkpoint()
			},
		},
	}); err == nil {
		cleanup()
		t.Fatalf("expected mismatch error when LiveDB points to dirB, got dir=%q", dir)
	} else if !strings.Contains(err.Error(), "does not match open DB directory") {
		t.Fatalf("expected mismatch error, got %v", err)
	}
	if calledB {
		t.Fatal("expected mismatched LiveDB.Checkpoint() not to be called")
	}

	calledEmpty := false
	if dir, cleanup, err := StageSnapshotDir(ctx, dirA, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB: checkpointHookDB{
			dir: "",
			checkpoint: func() error {
				calledEmpty = true
				return nil
			},
		},
	}); err == nil {
		cleanup()
		t.Fatalf("expected empty-dir error for LiveDB, got dir=%q", dir)
	} else if !strings.Contains(err.Error(), "empty directory") {
		t.Fatalf("expected empty directory error, got %v", err)
	}
	if calledEmpty {
		t.Fatal("expected empty-dir LiveDB.Checkpoint() not to be called")
	}

	// Trailing-whitespace sibling directories ("db" vs "db ") must NOT be
	// trimmed into matching each other. Windows Win32 strips trailing spaces
	// from directory names, so skip only the trailing-space subcase on Windows.
	if runtime.GOOS != "windows" {
		wsBase := t.TempDir()
		wsDir := filepath.Join(wsBase, "db")
		wsDirSpace := wsDir + " "
		dbWS := openStagingTestDB(t, wsDir)
		defer func() { _ = dbWS.Close() }()
		dbWSSpace := openStagingTestDB(t, wsDirSpace)
		defer func() { _ = dbWSSpace.Close() }()

		calledWS := false
		if dir, cleanup, err := StageSnapshotDir(ctx, wsDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB: checkpointHookDB{
				dir: dbWSSpace.Dir(),
				checkpoint: func() error {
					calledWS = true
					return dbWSSpace.Checkpoint()
				},
			},
		}); err == nil {
			cleanup()
			t.Fatalf("expected mismatch error for trailing-whitespace sibling dir, got dir=%q", dir)
		} else if !strings.Contains(err.Error(), "does not match open DB directory") {
			t.Fatalf("expected mismatch error for trailing-whitespace sibling dir, got %v", err)
		}
		if calledWS {
			t.Fatal("expected mismatched trailing-whitespace LiveDB.Checkpoint() not to be called")
		}
	}

	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no staged entries in %q, got %d", stagingRoot, len(entries))
	}
}

func TestStageSnapshotDir_CheckpointRedirectedSymlinkCreatesNoDirInsideSource(t *testing.T) {
	requireSnapshotStagingSupported(t)
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on Windows")
	}
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d, err := db.Open(db.Options{Dir: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.SetSync([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}

	safeTarget := filepath.Join(base, "safe-stage")
	if err := os.MkdirAll(safeTarget, 0o700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(base, "stage-alias")
	if err := os.Symlink(safeTarget, alias); err != nil {
		t.Fatal(err)
	}
	stagingRoot := filepath.Join(alias, "sub", "leaf")
	escapeTarget := filepath.Join(dbDir, "must-not-exist")

	dir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB: checkpointHookDB{
			dir: d.Dir(),
			checkpoint: func() error {
				if rmErr := os.Remove(alias); rmErr != nil {
					return rmErr
				}
				if symErr := os.Symlink(escapeTarget, alias); symErr != nil {
					return symErr
				}
				return d.Checkpoint()
			},
		},
	})
	if err == nil {
		cleanup()
		t.Fatalf("expected error when staging alias is redirected into dbDir during checkpoint, got dir=%q", dir)
	}
	if _, statErr := os.Lstat(escapeTarget); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected %q not to be created inside dbDir, statErr=%v", escapeTarget, statErr)
	}
	if _, statErr := os.Lstat(filepath.Join(escapeTarget, "sub")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected no subdirectory created inside dbDir, statErr=%v", statErr)
	}
}

func TestStageSnapshotDir_IndexSwapFinishingBetweenChecksUsesSingleClassification(t *testing.T) {
	requireSnapshotStagingSupported(t)
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	stagingRoot := filepath.Join(base, "staging")

	d, err := db.Open(db.Options{Dir: dbDir})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.SetSync([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	dDir := d.Dir()
	dInfo := d.DirInfo()
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	idxPath := filepath.Join(dbDir, "index.db")
	idxBackup := filepath.Join(base, "index.db.backup")
	readyPath := filepath.Join(dbDir, "index.db.new.ready")
	restored := false
	defer func() {
		if !restored {
			_ = os.Remove(readyPath)
			_ = os.Rename(idxBackup, idxPath)
		}
	}()
	if renErr := os.Rename(idxPath, idxBackup); renErr != nil {
		t.Fatal(renErr)
	}
	if err := os.WriteFile(readyPath, []byte("swap-in-progress"), 0o600); err != nil {
		t.Fatal(err)
	}

	origCheck := checkUnfinishedIndexSwapForStage
	defer func() { checkUnfinishedIndexSwapForStage = origCheck }()

	var swapCheckCalls int
	checkUnfinishedIndexSwapForStage = func(dir string) error {
		swapCheckCalls++
		err := origCheck(dir)
		if swapCheckCalls == 1 && errors.Is(err, errUnfinishedIndexSwap) {
			// Simulate the index swap finishing right after the first check.
			_ = os.Remove(readyPath)
			if renErr := os.Rename(idxBackup, idxPath); renErr != nil {
				return renErr
			}
			restored = true
		}
		return err
	}

	stageDir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB: checkpointHookDB{
			dir:     dDir,
			dirInfo: dInfo,
			checkpoint: func() error {
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("expected live fallback staging to succeed after swap finishes, got %v (swapCheckCalls=%d)", err, swapCheckCalls)
	}
	defer cleanup()
	if swapCheckCalls != 1 {
		t.Fatalf("expected single swap-artifact check per attempt, got %d", swapCheckCalls)
	}
	if _, statErr := os.Stat(filepath.Join(stageDir, "index.db")); statErr != nil {
		t.Fatalf("expected staged index.db to exist, got %v", statErr)
	}
}

func TestStageSnapshot_ChecksRebindSupportBeforeCheckpointOrCopy(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	stagingRoot := filepath.Join(t.TempDir(), "stage")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(dbDir): %v", err)
	}
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll(stagingRoot): %v", err)
	}
	origCheck := checkDurableRootSnapshotRebindSupported
	checkDurableRootSnapshotRebindSupported = func() error {
		return rootpublication.ErrNamespacePersistenceUnsupported
	}
	defer func() { checkDurableRootSnapshotRebindSupported = origCheck }()

	checkpointCalled := false
	_, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB: checkpointHookDB{
			dir: dbDir,
			checkpoint: func() error {
				checkpointCalled = true
				return errors.New("checkpoint must not run when rebind is unsupported")
			},
		},
	})
	if cleanup != nil {
		cleanup()
	}
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected errors.ErrUnsupported, got %v", err)
	}
	if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
		t.Fatalf("expected ErrNamespacePersistenceUnsupported, got %v", err)
	}
	if checkpointCalled {
		t.Fatal("expected StageSnapshotDir to reject before calling Checkpoint")
	}
	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatalf("ReadDir(stagingRoot): %v", readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no staging dir entries created, got %d", len(entries))
	}
}

type contextCheckpointHookDB struct {
	dir               string
	dirInfo           os.FileInfo
	checkpointContext func(ctx context.Context) error
	legacyCalled      bool
}

func (c *contextCheckpointHookDB) Dir() string { return c.dir }
func (c *contextCheckpointHookDB) DirInfo() os.FileInfo {
	if c.dirInfo != nil {
		return c.dirInfo
	}
	if c.dir == "" {
		return nil
	}
	info, err := os.Stat(c.dir)
	if err != nil {
		return nil
	}
	return info
}
func (c *contextCheckpointHookDB) Checkpoint() error {
	c.legacyCalled = true
	return errors.New("legacy Checkpoint should not be called for ContextCheckpointDB")
}
func (c *contextCheckpointHookDB) CheckpointContext(ctx context.Context) error {
	return c.checkpointContext(ctx)
}

func TestStageSnapshot_CheckpointContextCancellation(t *testing.T) {
	requireSnapshotStagingSupported(t)
	dbDir := filepath.Join(t.TempDir(), "db")
	stagingRoot := filepath.Join(t.TempDir(), "stage")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll(stagingRoot): %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	entered := make(chan struct{})
	live := &contextCheckpointHookDB{
		dir: dbDir,
		checkpointContext: func(c context.Context) error {
			close(entered)
			<-c.Done()
			return c.Err()
		},
	}
	done := make(chan error, 1)
	go func() {
		_, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      live,
		})
		if cleanup != nil {
			cleanup()
		}
		done <- err
	}()
	<-entered
	cancel()
	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if live.legacyCalled {
		t.Fatal("expected CheckpointContext(ctx) to be called instead of legacy Checkpoint()")
	}
	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatalf("ReadDir(stagingRoot): %v", readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no staging dir created on canceled checkpoint, got %d", len(entries))
	}

	// Legacy CheckpointDB (without CheckpointContext) checks ctx immediately
	// after Checkpoint() completes and aborts staging without leaving residue.
	ctxLegacy, cancelLegacy := context.WithCancel(context.Background())
	legacyLive := checkpointHookDB{
		dir: dbDir,
		checkpoint: func() error {
			cancelLegacy()
			return nil
		},
	}
	_, cleanupLegacy, legacyErr := StageSnapshotDir(ctxLegacy, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      legacyLive,
	})
	if cleanupLegacy != nil {
		cleanupLegacy()
	}
	if !errors.Is(legacyErr, context.Canceled) {
		t.Fatalf("expected context.Canceled after legacy Checkpoint(), got %v", legacyErr)
	}
}

func TestStageSnapshot_ReadOnlyLiveDBDoesNotCheckpoint(t *testing.T) {
	requireSnapshotStagingSupported(t)
	dbDir := filepath.Join(t.TempDir(), "db")
	stagingRoot := filepath.Join(t.TempDir(), "stage")
	d := openStagingTestDB(t, dbDir)
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.MkdirAll(stagingRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll(stagingRoot): %v", err)
	}
	checkpointCalled := false
	roHandle := checkpointHookDB{
		dir: dbDir,
		checkpoint: func() error {
			checkpointCalled = true
			return db.ErrReadOnly
		},
	}
	stageDir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      roHandle,
	})
	if err != nil {
		t.Fatalf("expected verified shared staging to succeed with read-only LiveDB, got %v", err)
	}
	defer cleanup()
	if checkpointCalled {
		t.Fatal("expected Checkpoint not to be called when shared PrepareSnapshot succeeded")
	}
	if _, statErr := os.Stat(filepath.Join(stageDir, "index.db")); statErr != nil {
		t.Fatalf("expected staged index.db to exist, got %v", statErr)
	}
}

func TestStageIncrementalSnapshot_CheckpointContextCancellation(t *testing.T) {
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	backend := NewMemoryBackend()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := StageIncrementalSnapshot(ctx, d, dbDir, backend, "p", nil, PublishOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from StageIncrementalSnapshot, got %v", err)
	}
	page, listErr := backend.List(context.Background(), "", "", 100)
	if listErr != nil {
		t.Fatalf("backend.List: %v", listErr)
	}
	if len(page.Objects) != 0 {
		t.Fatalf("expected no remote objects published on canceled export, got %v", page.Objects)
	}
}

func TestStageSnapshot_ExcludesValidityMarkerFromCopyAndBudget(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	dbDir := filepath.Join(t.TempDir(), "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	// Write a valid local-only .objstore_valid.json padded to ~2 MiB so any
	// accidental copy or budget charge would immediately exceed MaxBytes=1 MiB.
	markerBody := `{"snapshot_id":"local-valid","remote_backed":false` + strings.Repeat(" ", 2<<20) + `}`
	markerPath := filepath.Join(dbDir, validityMarkerFileName)
	if err := os.WriteFile(markerPath, []byte(markerBody), 0o600); err != nil {
		t.Fatalf("WriteFile(%s): %v", markerPath, err)
	}

	staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:   d,
		MaxBytes: 1 << 20, // 1 MiB: plenty for the tiny DB, strictly below the 2 MiB marker
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir with 2 MiB valid marker and 1 MiB MaxBytes: %v", err)
	}
	defer cleanup()

	if _, statErr := os.Lstat(filepath.Join(staged, validityMarkerFileName)); !os.IsNotExist(statErr) {
		t.Fatalf("expected %s excluded from staged snapshot dir, lstat err=%v", validityMarkerFileName, statErr)
	}
	if _, statErr := os.Stat(filepath.Join(staged, "index.db")); statErr != nil {
		t.Fatalf("expected staged index.db present, stat err=%v", statErr)
	}
}

func TestStageSnapshot_EncryptedKeyedReadOnlyLiveDB(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	encDir := filepath.Join(t.TempDir(), "ro-enc-db")
	var key [crypto.AES256KeySize]byte
	for i := range key {
		key[i] = byte(0x73 ^ i)
	}
	kr, err := crypto.NewSingleKeyRing(1, key[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing: %v", err)
	}

	rwOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
	rwOpts.EncryptionKeyRing = kr
	rwOpts.ValueLog.PointerThreshold = 64
	rw, err := treedb.Open(rwOpts)
	if err != nil {
		t.Fatalf("treedb.Open(rw encrypted): %v", err)
	}
	wantVal := bytes.Repeat([]byte("ro-encrypted-secret-"), 24)
	if err := rw.SetSync([]byte("secret-key"), wantVal); err != nil {
		_ = rw.Close()
		t.Fatalf("SetSync: %v", err)
	}
	if err := rw.Checkpoint(); err != nil {
		_ = rw.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := rw.Close(); err != nil {
		t.Fatalf("Close(rw): %v", err)
	}

	roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
	roOpts.ReadOnly = true
	roOpts.EncryptionKeyRing = kr
	ro, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("treedb.Open(ro encrypted): %v", err)
	}
	defer func() { _ = ro.Close() }()

	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	verifyCalls := 0
	keyedVerify := func(_ context.Context, stageDir string) error {
		vOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, stageDir)
		vOpts.ReadOnly = true
		vOpts.EncryptionKeyRing = kr
		vdb, openErr := treedb.Open(vOpts)
		if openErr != nil {
			return openErr
		}
		defer func() { _ = vdb.Close() }()
		got, getErr := vdb.Get([]byte("secret-key"))
		if getErr != nil {
			return getErr
		}
		if !bytes.Equal(got, wantVal) {
			return errors.New("unexpected decrypted value in staged read-only copy")
		}
		verifyCalls++
		return nil
	}

	// (a) Keyless closed staging (LiveDB == nil) must fail closed even while a
	// keyed read-only handle is open in the same process (no ambient DirCipher).
	if dir, cleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		VerifySnapshot: keyedVerify,
	}); err == nil {
		cleanup()
		t.Fatalf("expected keyless LiveDB==nil encrypted staging to fail closed, got dir=%q", dir)
	} else if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected crypto.ErrMissingKeyRing for LiveDB==nil, got %v", err)
	}

	// (b) Keyless read-only LiveDB (no FrameCipher) must fail closed.
	keylessRO := checkpointHookDB{
		dir:        ro.Dir(),
		checkpoint: func() error { return db.ErrReadOnly },
	}
	if dir, cleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         keylessRO,
		VerifySnapshot: keyedVerify,
	}); err == nil {
		cleanup()
		t.Fatalf("expected keyless read-only LiveDB encrypted staging to fail closed, got dir=%q", dir)
	} else if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected crypto.ErrMissingKeyRing for keyless read-only LiveDB, got %v", err)
	}

	// (c) Keyed read-only LiveDB without VerifySnapshot still fails closed.
	if dir, cleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      ro,
	}); err == nil {
		cleanup()
		t.Fatalf("expected keyed read-only LiveDB without VerifySnapshot to fail closed, got dir=%q", dir)
	} else if !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("expected crypto.ErrMissingKeyRing without VerifySnapshot, got %v", err)
	}
	if verifyCalls != 0 {
		t.Fatalf("expected VerifySnapshot not called on fail-closed attempts, got %d", verifyCalls)
	}

	// (d) Keyed read-only LiveDB with keyed VerifySnapshot succeeds under the
	// shared source lock without calling Checkpoint().
	staged, cleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         ro,
		VerifySnapshot: keyedVerify,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(keyed read-only LiveDB + VerifySnapshot): %v", err)
	}
	defer cleanup()
	if verifyCalls != 1 {
		t.Fatalf("expected VerifySnapshot called once, got %d", verifyCalls)
	}
	if _, statErr := os.Stat(filepath.Join(staged, "index.db")); statErr != nil {
		t.Fatalf("expected staged index.db present, stat err=%v", statErr)
	}
}

func TestStageSnapshot_PermanentCopyWriteErrorNotRetriedOrMaskedByBudget(t *testing.T) {
	requireSnapshotStagingSupported(t)
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Compute total staged source size so MaxBytes allows 1 attempt (plus small
	// headroom) but a 2nd attempt would exceed MaxBytes and mask the write error
	// with ErrStagingBudgetExceeded if permanent write errors were retried.
	metaFiles, immFiles, err := walkSnapshotFiles(context.Background(), dbDir)
	if err != nil {
		t.Fatalf("walkSnapshotFiles: %v", err)
	}
	var sourceBytes int64
	for _, rel := range append(metaFiles, immFiles...) {
		info, statErr := os.Stat(filepath.Join(dbDir, filepath.FromSlash(rel)))
		if statErr != nil {
			t.Fatalf("stat %q: %v", rel, statErr)
		}
		sourceBytes += info.Size()
	}
	if sourceBytes <= 0 {
		t.Fatalf("expected positive sourceBytes, got %d", sourceBytes)
	}
	tightBudget := sourceBytes + 1024

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	attempts := 0
	origAttemptHook := liveSnapshotStageAttemptHook
	liveSnapshotStageAttemptHook = func(attempt int) func() {
		attempts++
		return nil
	}
	t.Cleanup(func() { liveSnapshotStageAttemptHook = origAttemptHook })

	// Inject syscall.ENOSPC on the first write (after budget.add has already
	// charged the chunk bytes, so a retry would blow tightBudget).
	origWrite := stageCopyWriteFunc
	stageCopyWriteFunc = func(f *os.File, p []byte) (int, error) {
		return 0, syscall.ENOSPC
	}
	t.Cleanup(func() { stageCopyWriteFunc = origWrite })

	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		MaxBytes:    tightBudget,
	})
	if err == nil {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected StageSnapshotDir to fail on ENOSPC, got staged=%q", staged)
	}
	if attempts != 1 {
		t.Fatalf("expected permanent ENOSPC write error not to be retried (attempts=%d, want 1); err=%v", attempts, err)
	}
	if !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("expected errors.Is(err, syscall.ENOSPC), got %v", err)
	}
	if errors.Is(err, ErrStagingBudgetExceeded) {
		t.Fatalf("permanent ENOSPC error was masked by ErrStagingBudgetExceeded: %v", err)
	}
}

func TestStageSnapshot_RetriesWhenIndexDBMomentarilyMissingDuringOnlineSwap(t *testing.T) {
	requireSnapshotStagingSupported(t)
	if runtime.GOOS == "windows" {
		t.Skip("Windows forbids renaming an open/mmapped index.db file")
	}
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	indexPath := filepath.Join(dbDir, "index.db")
	savedIndex := filepath.Join(base, "index.db.hidden")
	attempts := 0
	hidden := false
	origAttemptHook := liveSnapshotStageAttemptHook
	liveSnapshotStageAttemptHook = func(attempt int) func() {
		attempts++
		if attempt == 0 && !hidden {
			if err := os.Rename(indexPath, savedIndex); err != nil {
				t.Errorf("hide index.db on attempt 0: %v", err)
			} else {
				hidden = true
			}
		} else if attempt == 1 && hidden {
			if err := os.Rename(savedIndex, indexPath); err != nil {
				t.Errorf("restore index.db on attempt 1: %v", err)
			} else {
				hidden = false
			}
		}
		return nil
	}
	t.Cleanup(func() {
		liveSnapshotStageAttemptHook = origAttemptHook
		if hidden {
			_ = os.Rename(savedIndex, indexPath)
		}
	})

	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err != nil {
		t.Fatalf("expected live StageSnapshotDir to retry after momentary missing index.db, got %v", err)
	}
	defer cleanup()
	if attempts != 2 {
		t.Fatalf("expected 2 attempts (miss then retry success), got %d", attempts)
	}
	if _, statErr := os.Stat(filepath.Join(staged, "index.db")); statErr != nil {
		t.Fatalf("expected staged index.db present after retry, stat err=%v", statErr)
	}
}

var _ StageLiveDB = (*treedb.DB)(nil)

type customDirInfoStageLiveDB struct {
	dir     string
	dirInfo os.FileInfo
}

func (c customDirInfoStageLiveDB) Dir() string          { return c.dir }
func (c customDirInfoStageLiveDB) Checkpoint() error    { return nil }
func (c customDirInfoStageLiveDB) DirInfo() os.FileInfo { return c.dirInfo }

func TestStageSnapshot_RejectsLiveDBReplacedDirectoryBeforeStaging(t *testing.T) {
	requireSnapshotStagingSupported(t)
	if runtime.GOOS == "windows" {
		t.Skip("renaming open database directory is not supported on Windows")
	}
	base := t.TempDir()
	dirA := filepath.Join(base, "db-a")
	dirB := filepath.Join(base, "db-b")
	movedA := filepath.Join(base, "db-a-moved")
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	db1 := openStagingTestDB(t, dirA)
	defer func() { _ = db1.Close() }()
	if err := db1.SetSync([]byte("owner"), []byte("db1")); err != nil {
		t.Fatal(err)
	}
	if err := db1.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	db2 := openStagingTestDB(t, dirB)
	if err := db2.SetSync([]byte("owner"), []byte("db2-replacement")); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Checkpoint(); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	// Replace dirA with dirB at the exact same pathname before staging.
	if err := os.Rename(dirA, movedA); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dirB, dirA); err != nil {
		_ = os.Rename(movedA, dirA)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(movedA)
	})

	staged, cleanup, err := StageSnapshotDir(context.Background(), dirA, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      db1,
	})
	if err == nil {
		cleanup()
		t.Fatalf("expected StageSnapshotDir to reject replaced LiveDB directory, got staged=%q", staged)
	}
	if !strings.Contains(err.Error(), "does not match open DB directory") {
		t.Fatalf("expected open DB directory mismatch error, got %v", err)
	}
}

func TestStageSnapshot_RejectsLiveDBWithoutOpenTimeDirIdentity(t *testing.T) {
	requireSnapshotStagingSupported(t)
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	t.Run("nil_DirInfo", func(t *testing.T) {
		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      customDirInfoStageLiveDB{dir: dbDir, dirInfo: nil},
		})
		if err == nil {
			cleanup()
			t.Fatalf("expected failure when LiveDB.DirInfo() returns nil, got staged=%q", staged)
		}
		if !strings.Contains(err.Error(), "DirInfo") {
			t.Fatalf("expected DirInfo error, got %v", err)
		}
	})

	t.Run("non_directory_DirInfo", func(t *testing.T) {
		regFile := filepath.Join(base, "not-a-dir.txt")
		if err := os.WriteFile(regFile, []byte("file"), 0o600); err != nil {
			t.Fatal(err)
		}
		regInfo, err := os.Stat(regFile)
		if err != nil {
			t.Fatal(err)
		}
		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      customDirInfoStageLiveDB{dir: dbDir, dirInfo: regInfo},
		})
		if err == nil {
			cleanup()
			t.Fatalf("expected failure when LiveDB.DirInfo() returns non-directory FileInfo, got staged=%q", staged)
		}
		if !strings.Contains(err.Error(), "DirInfo") {
			t.Fatalf("expected DirInfo error, got %v", err)
		}
	})
}

func TestStageSnapshot_LiveCopyStaysBoundToOriginalSourceOnPathSwap(t *testing.T) {
	requireSnapshotStagingSupported(t)
	if runtime.GOOS == "windows" {
		t.Skip("renaming open database directory is not supported on Windows")
	}
	base := t.TempDir()
	dirA := filepath.Join(base, "db-a")
	dirB := filepath.Join(base, "db-b")
	movedA := filepath.Join(base, "db-a-moved")
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	db1 := openStagingTestDB(t, dirA)
	defer func() { _ = db1.Close() }()
	if err := db1.SetSync([]byte("which"), []byte("from-db1-original")); err != nil {
		t.Fatal(err)
	}
	if err := db1.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	db2 := openStagingTestDB(t, dirB)
	if err := db2.SetSync([]byte("which"), []byte("from-db2-swapped")); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Checkpoint(); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	swapped := false
	origHook := liveSnapshotStageAttemptHook
	liveSnapshotStageAttemptHook = func(attempt int) func() {
		if !swapped {
			swapped = true
			if err := os.Rename(dirA, movedA); err != nil {
				t.Errorf("rename dirA aside: %v", err)
				return nil
			}
			if err := os.Rename(dirB, dirA); err != nil {
				t.Errorf("rename dirB into dirA: %v", err)
			}
		}
		return nil
	}
	t.Cleanup(func() {
		liveSnapshotStageAttemptHook = origHook
		_ = os.RemoveAll(movedA)
	})

	staged, cleanup, err := StageSnapshotDir(context.Background(), dirA, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      db1,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	defer cleanup()

	// Verify the staged copy came exclusively from db1's bound srcRoot (never dirB).
	roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, staged)
	roOpts.ReadOnly = true
	opened, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("open staged snapshot: %v", err)
	}
	defer func() { _ = opened.Close() }()
	got, err := opened.Get([]byte("which"))
	if err != nil {
		t.Fatalf("Get(which): %v", err)
	}
	if string(got) != "from-db1-original" {
		t.Fatalf("staged snapshot read from swapped replacement! got=%q want=%q", string(got), "from-db1-original")
	}
}

func TestCreateAndValidateStagingRoot_BindsEachParentComponentAndRejectsSourceInode(t *testing.T) {
	t.Run("rejects_symlink_child_component", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("creating directory symlinks requires elevated privileges on Windows")
		}
		base := t.TempDir()
		srcDir := filepath.Join(base, "db")
		outsideDir := filepath.Join(base, "outside")
		if err := os.MkdirAll(srcDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(outsideDir, 0o700); err != nil {
			t.Fatal(err)
		}
		srcInfo, err := os.Lstat(srcDir)
		if err != nil {
			t.Fatal(err)
		}
		parentPath := filepath.Join(base, "parent")
		targetRoot := filepath.Join(parentPath, "child", "leaf")

		origHook := afterOpenStagingRootComponentHook
		afterOpenStagingRootComponentHook = func(curPath string) {
			if filepath.Base(curPath) == "parent" {
				_ = os.Symlink(outsideDir, filepath.Join(curPath, "child"))
			}
		}
		t.Cleanup(func() { afterOpenStagingRootComponentHook = origHook })

		_, rootHandle, _, err := createAndValidateStagingRoot(context.Background(), targetRoot, srcDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected symlink child component to be rejected")
		}
		if !strings.Contains(err.Error(), "not a real directory") {
			t.Fatalf("unexpected error: %v", err)
		}
		if _, statErr := os.Lstat(filepath.Join(outsideDir, "leaf")); !os.IsNotExist(statErr) {
			t.Fatalf("child directory was created inside symlink target! statErr=%v", statErr)
		}
	})

	t.Run("binds_parent_handle_on_path_swap", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("renaming open directory / creating symlinks is not supported on Windows")
		}
		base := t.TempDir()
		srcDir := filepath.Join(base, "db")
		if err := os.MkdirAll(srcDir, 0o700); err != nil {
			t.Fatal(err)
		}
		srcInfo, err := os.Lstat(srcDir)
		if err != nil {
			t.Fatal(err)
		}
		parentPath := filepath.Join(base, "parent")
		movedParent := filepath.Join(base, "parent-moved")
		targetRoot := filepath.Join(parentPath, "child")

		origHook := afterOpenStagingRootComponentHook
		afterOpenStagingRootComponentHook = func(curPath string) {
			if filepath.Base(curPath) == "parent" {
				if renameErr := os.Rename(curPath, movedParent); renameErr == nil {
					_ = os.Symlink(srcDir, curPath)
				}
			}
		}
		t.Cleanup(func() { afterOpenStagingRootComponentHook = origHook })

		_, rootHandle, _, err := createAndValidateStagingRoot(context.Background(), targetRoot, srcDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected swapped parent path to fail validation")
		}
		if _, statErr := os.Lstat(filepath.Join(srcDir, "child")); !os.IsNotExist(statErr) {
			t.Fatalf("child directory was created inside source directory after parent swap! statErr=%v", statErr)
		}
	})

	t.Run("rejects_base_matching_source_inode", func(t *testing.T) {
		base := t.TempDir()
		realSrc := filepath.Join(base, "real-src")
		disjointDir := filepath.Join(base, "disjoint-src")
		if err := os.MkdirAll(realSrc, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(disjointDir, 0o700); err != nil {
			t.Fatal(err)
		}
		srcInfo, err := os.Lstat(realSrc)
		if err != nil {
			t.Fatal(err)
		}
		nestedStage := filepath.Join(realSrc, "nested", "stage")

		_, rootHandle, _, err := createAndValidateStagingRoot(context.Background(), nestedStage, disjointDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected staging root under matching source inode to be rejected")
		}
		if !strings.Contains(err.Error(), "must not be equal to or inside source database directory") {
			t.Fatalf("unexpected error: %v", err)
		}
		if _, statErr := os.Lstat(filepath.Join(realSrc, "nested")); !os.IsNotExist(statErr) {
			t.Fatalf("nested child directory was created inside source inode! statErr=%v", statErr)
		}
	})
}

func TestOpenValidatedStagingRoot_RejectsSourceInodeOrPathSwap(t *testing.T) {
	t.Run("rejects_matching_source_inode", func(t *testing.T) {
		base := t.TempDir()
		realSrc := filepath.Join(base, "real-src")
		disjointDir := filepath.Join(base, "disjoint-src")
		if err := os.MkdirAll(realSrc, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(disjointDir, 0o700); err != nil {
			t.Fatal(err)
		}
		srcInfo, err := os.Lstat(realSrc)
		if err != nil {
			t.Fatal(err)
		}
		_, rootHandle, _, err := openValidatedStagingRoot(context.Background(), realSrc, disjointDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected default staging root matching source inode to be rejected")
		}
		if !strings.Contains(err.Error(), "must not be equal to or inside source database directory") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("rejects_ancestor_matching_source_inode", func(t *testing.T) {
		base := t.TempDir()
		realSrc := filepath.Join(base, "real-src")
		subDir := filepath.Join(realSrc, "sub")
		disjointDir := filepath.Join(base, "disjoint-src")
		if err := os.MkdirAll(subDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(disjointDir, 0o700); err != nil {
			t.Fatal(err)
		}
		srcInfo, err := os.Lstat(realSrc)
		if err != nil {
			t.Fatal(err)
		}
		_, rootHandle, _, err := openValidatedStagingRoot(context.Background(), subDir, disjointDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected default staging root nested inside source inode to be rejected")
		}
		if !strings.Contains(err.Error(), "must not be equal to or inside source database directory") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("rejects_path_swap_after_open", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("renaming open directory handle is not supported on Windows")
		}
		base := t.TempDir()
		srcDir := filepath.Join(base, "db")
		stageRoot := filepath.Join(base, "stage-root")
		otherDir := filepath.Join(base, "other-dir")
		movedStage := filepath.Join(base, "stage-root-moved")
		for _, d := range []string{srcDir, stageRoot, otherDir} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		srcInfo, err := os.Lstat(srcDir)
		if err != nil {
			t.Fatal(err)
		}
		canonicalStage, err := canonicalizeStagingRoot(stageRoot)
		if err != nil {
			t.Fatal(err)
		}

		origHook := afterOpenValidatedStagingRootDirHook
		afterOpenValidatedStagingRootDirHook = func(resolvedRoot string) {
			if renameErr := os.Rename(resolvedRoot, movedStage); renameErr == nil {
				_ = os.Rename(otherDir, resolvedRoot)
			}
		}
		t.Cleanup(func() { afterOpenValidatedStagingRootDirHook = origHook })

		_, rootHandle, _, err := openValidatedStagingRoot(context.Background(), canonicalStage, srcDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected swapped default staging root to be rejected")
		}
		if !strings.Contains(err.Error(), "changed during validation") {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("rejects_self_symlink_swap_after_open", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("renaming open directory handle / creating symlinks is not supported on Windows")
		}
		base := t.TempDir()
		srcDir := filepath.Join(base, "db")
		stageRoot := filepath.Join(base, "stage-root")
		movedStage := filepath.Join(base, "stage-root-moved")
		for _, d := range []string{srcDir, stageRoot} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		srcInfo, err := os.Lstat(srcDir)
		if err != nil {
			t.Fatal(err)
		}
		canonicalStage, err := canonicalizeStagingRoot(stageRoot)
		if err != nil {
			t.Fatal(err)
		}

		origHook := afterOpenValidatedStagingRootDirHook
		afterOpenValidatedStagingRootDirHook = func(resolvedRoot string) {
			if renameErr := os.Rename(resolvedRoot, movedStage); renameErr == nil {
				_ = os.Symlink(movedStage, resolvedRoot)
			}
		}
		t.Cleanup(func() { afterOpenValidatedStagingRootDirHook = origHook })

		_, rootHandle, _, err := openValidatedStagingRoot(context.Background(), canonicalStage, srcDir, srcInfo, nil)
		if rootHandle != nil {
			_ = rootHandle.Close()
		}
		if err == nil {
			t.Fatal("expected self-symlink-swapped default staging root to be rejected")
		}
		if !strings.Contains(err.Error(), "changed during validation") {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestCheckNoUnrecoveredWALInRoot_HonorsContextCancellation(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "commit-l0-000001.log"), []byte("wal"), 0o600); err != nil {
		t.Fatal(err)
	}
	srcRoot, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer srcRoot.Close()
	srcInfo, err := srcRoot.Stat(".")
	if err != nil {
		t.Fatal(err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := checkNoUnrecoveredWALInRoot(canceledCtx, srcRoot, dir, srcInfo); !errors.Is(err, context.Canceled) {
		t.Fatalf("checkNoUnrecoveredWALInRoot(canceled) err=%v, want context.Canceled", err)
	}
	if err := checkNoUnrecoveredWALInRoot(context.Background(), srcRoot, dir, srcInfo); err == nil || !strings.Contains(err.Error(), "unrecovered WAL") {
		t.Fatalf("checkNoUnrecoveredWALInRoot(active) err=%v, want unrecovered WAL error", err)
	}
}

func TestStageSnapshot_RejectsRemoteSnapshotAndLegacyMarkersAndSkipsCheckpoint(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openStagingTestDB(t, srcDir)
	largeVal := bytes.Repeat([]byte("remote-backed-payload-"), 128)
	if err := d.SetSync([]byte("k-large"), largeVal); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	mem := NewMemoryBackend()
	if _, err := PublishSnapshot(ctx, d, srcDir, mem, "tenant/remote", PublishOptions{
		SnapshotID: "snap-remote-test",
	}); err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. OpenRemoteSnapshot directory must record remote_backed=true and be rejected by StageSnapshotDir.
	roSnapDir := filepath.Join(t.TempDir(), "ro-snap")
	roHandle, err := OpenRemoteSnapshot(ctx, roSnapDir, mem, "tenant/remote", OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot: %v", err)
	}
	if marker, ok := readValidityMarker(roSnapDir); !ok || !marker.RemoteBacked || marker.Hybrid {
		_ = roHandle.Close()
		t.Fatalf("expected OpenRemoteSnapshot marker RemoteBacked=true Hybrid=false, got ok=%v marker=%+v", ok, marker)
	}
	if err := roHandle.Close(); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, roSnapDir, StageDirOptions{PrivateClosed: true}); err == nil {
		cleanup()
		t.Fatalf("expected StageSnapshotDir to reject OpenRemoteSnapshot dir, got %q", staged)
	} else if !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot guidance, got %v", err)
	}

	// 2. OpenRemoteBackend directory must also be rejected by StageSnapshotDir.
	roBackendDir := filepath.Join(t.TempDir(), "ro-backend")
	rbHandle, err := OpenRemoteBackend(ctx, roBackendDir, mem, "tenant/remote", OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteBackend: %v", err)
	}
	if err := rbHandle.Close(); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, roBackendDir, StageDirOptions{PrivateClosed: true}); err == nil {
		cleanup()
		t.Fatalf("expected StageSnapshotDir to reject OpenRemoteBackend dir, got %q", staged)
	} else if !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot guidance, got %v", err)
	}

	// 3. Legacy read-only remote marker (no remote_backed field, non-empty digests) must be rejected.
	legacyDir := filepath.Join(t.TempDir(), "legacy-remote")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "index.db"), []byte("meta"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, validityMarkerFileName), []byte(`{"snapshot_id":"s1","meta_sha256":"abc","manifest_sha256":"def"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if staged, cleanup, err := StageSnapshotDir(ctx, legacyDir, StageDirOptions{PrivateClosed: true}); err == nil {
		cleanup()
		t.Fatalf("expected StageSnapshotDir to reject legacy remote marker dir, got %q", staged)
	} else if !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot guidance, got %v", err)
	}

	// 4. Explicit local marker (remote_backed=false) remains accepted.
	localDir := filepath.Join(t.TempDir(), "local-explicit")
	localDB := openStagingTestDB(t, localDir)
	if err := localDB.Checkpoint(); err != nil {
		_ = localDB.Close()
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localDir, validityMarkerFileName), []byte(`{"snapshot_id":"local-valid","remote_backed":false}`), 0o600); err != nil {
		_ = localDB.Close()
		t.Fatal(err)
	}
	stagedLocal, cleanupLocal, err := StageSnapshotDir(ctx, localDir, StageDirOptions{LiveDB: localDB})
	if err != nil {
		_ = localDB.Close()
		t.Fatalf("expected explicit remote_backed=false marker to be accepted, got %v", err)
	}
	cleanupLocal()
	_ = stagedLocal

	// 5. Remote-backed exclusively-locked LiveDB source must fail BEFORE calling Checkpoint().
	if err := os.WriteFile(filepath.Join(localDir, validityMarkerFileName), []byte(`{"snapshot_id":"remote-live","remote_backed":true}`), 0o600); err != nil {
		_ = localDB.Close()
		t.Fatal(err)
	}
	checkpointCalls := 0
	_, cleanupRemoteLive, err := StageSnapshotDir(ctx, localDir, StageDirOptions{
		LiveDB: checkpointHookDB{
			dir: localDB.Dir(),
			checkpoint: func() error {
				checkpointCalls++
				return localDB.Checkpoint()
			},
		},
	})
	_ = localDB.Close()
	if cleanupRemoteLive != nil {
		cleanupRemoteLive()
	}
	if err == nil {
		t.Fatal("expected StageSnapshotDir to reject remote-backed LiveDB source")
	}
	if !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot error, got %v", err)
	}
	if checkpointCalls != 0 {
		t.Fatalf("expected 0 Checkpoint calls on remote-backed source, got %d", checkpointCalls)
	}
}

func TestStageSnapshot_RejectsSymlinkWALInPrivateClosedAndSharedLockModes(t *testing.T) {
	requireSnapshotStagingSupported(t)
	if runtime.GOOS == "windows" {
		t.Skip("creating directory symlinks requires elevated privileges on Windows")
	}
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "closed-db")
	outsideDir := filepath.Join(base, "outside-clean")
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(outsideDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	d := openStagingTestDB(t, dbDir)
	if err := d.SetSync([]byte("k"), []byte("v")); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	walPath := filepath.Join(dbDir, "wal")
	if err := os.RemoveAll(walPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, walPath); err != nil {
		t.Fatal(err)
	}

	// 1. PrivateClosed staging must reject symlink wal fail-closed.
	if staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot:   stagingRoot,
		PrivateClosed: true,
	}); err == nil {
		cleanup()
		t.Fatalf("expected PrivateClosed StageSnapshotDir to reject symlink wal, got %q", staged)
	}

	// 2. Default closed shared-lock staging (PrepareSnapshot) must also reject symlink wal fail-closed.
	if staged, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
	}); err == nil {
		cleanup()
		t.Fatalf("expected shared-lock StageSnapshotDir to reject symlink wal, got %q", staged)
	}
}

func TestStageIncrementalSnapshot_StaysBoundToOriginalDirAfterCheckpointPathSwap(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("renaming open database directory is not supported on Windows")
	}
	ctx := context.Background()
	base := t.TempDir()
	dir1 := filepath.Join(base, "db1")
	dir2 := filepath.Join(base, "db2")
	moved1 := filepath.Join(base, "db1.moved")

	db1 := openStagingTestDB(t, dir1)
	defer func() {
		_ = db1.Close()
		_ = os.RemoveAll(moved1)
	}()
	large1 := bytes.Repeat([]byte("from-db1-"), 64)
	if err := db1.SetSync([]byte("k"), []byte("from-db1")); err != nil {
		t.Fatal(err)
	}
	if err := db1.SetSync([]byte("k-large"), large1); err != nil {
		t.Fatal(err)
	}
	if err := db1.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	db2 := openStagingTestDB(t, dir2)
	large2 := bytes.Repeat([]byte("from-db2-"), 64)
	if err := db2.SetSync([]byte("k"), []byte("from-db2")); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.SetSync([]byte("k-large"), large2); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Checkpoint(); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	swapped := false
	origHook := stageIncrementalAfterCheckpointHook
	stageIncrementalAfterCheckpointHook = func() {
		if !swapped {
			swapped = true
			if err := os.Rename(dir1, moved1); err != nil {
				t.Errorf("rename dir1 aside: %v", err)
				return
			}
			if err := os.Rename(dir2, dir1); err != nil {
				t.Errorf("rename dir2 into dir1: %v", err)
			}
		}
	}
	t.Cleanup(func() { stageIncrementalAfterCheckpointHook = origHook })

	backend := NewMemoryBackend()
	const prefix = "tenant/bound-inc"
	manifest, err := StageIncrementalSnapshot(ctx, db1, dir1, backend, prefix, nil, PublishOptions{
		SnapshotID: "snap-bound-inc-1",
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if !swapped {
		t.Fatal("expected post-checkpoint path swap hook to fire")
	}
	if err := PublishManifest(ctx, backend, prefix, manifest); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}

	restoredDir := filepath.Join(t.TempDir(), "restored")
	if _, _, err := RestoreSnapshot(ctx, backend, prefix, restoredDir); err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, restoredDir)
	roOpts.ReadOnly = true
	opened, err := treedb.Open(roOpts)
	if err != nil {
		t.Fatalf("treedb.Open(restored): %v", err)
	}
	defer func() { _ = opened.Close() }()
	got, err := opened.Get([]byte("k"))
	if err != nil {
		t.Fatalf("Get(k): %v", err)
	}
	if string(got) != "from-db1" {
		t.Fatalf("restored k=%q, want from-db1 (must never read swapped dir2)", string(got))
	}
	gotLarge, err := opened.Get([]byte("k-large"))
	if err != nil {
		t.Fatalf("Get(k-large): %v", err)
	}
	if !bytes.Equal(gotLarge, large1) {
		t.Fatalf("restored k-large came from swapped dir2 instead of bound srcRoot")
	}
}

func TestOpenSourceRegularInRootNoFollow_RejectsInRootParentSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("creating directory symlinks requires elevated privileges on Windows")
	}
	dir := t.TempDir()
	realDir := filepath.Join(dir, "real")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(realDir, "secret.txt"), []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(dir, "linkdir")); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	f, _, err := openSourceRegularInRootNoFollow(root, "linkdir/secret.txt")
	if f != nil {
		_ = f.Close()
	}
	if !errors.Is(err, errSnapshotSymlink) {
		t.Fatalf("expected errSnapshotSymlink for in-root parent symlink, got %v", err)
	}
}

type checkpointHookStageLiveDB struct {
	StageLiveDB
	onCheckpoint func()
}

func (d *checkpointHookStageLiveDB) Checkpoint() error {
	if err := d.StageLiveDB.Checkpoint(); err != nil {
		return err
	}
	if d.onCheckpoint != nil {
		d.onCheckpoint()
	}
	return nil
}

func TestStageSnapshot_ConsolidatesDescendantContainmentScans(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")

	liveDB := openStagingTestDB(t, dbDir)
	closed := false
	defer func() {
		if !closed {
			_ = liveDB.Close()
		}
	}()
	if err := liveDB.SetSync([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := liveDB.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	// Create a descendant directory inside dbDir so bind-mount alias checks
	// have a concrete child directory to match against.
	descDir := filepath.Join(dbDir, "nested-child")
	if err := os.MkdirAll(descDir, 0o700); err != nil {
		t.Fatal(err)
	}
	descInfo, err := os.Stat(descDir)
	if err != nil {
		t.Fatal(err)
	}

	var walks int
	origWalkHook := onStagingDescendantWalkForTest
	onStagingDescendantWalkForTest = func(_, _ string) {
		walks++
	}
	t.Cleanup(func() { onStagingDescendantWalkForTest = origWalkHook })

	// 1. Existing explicit staging root on live DB (checkpointed): 2 walks
	// (1 pre-checkpoint + 1 post-checkpoint, down from 5).
	existingRoot := filepath.Join(base, "stage-existing")
	if err := os.MkdirAll(existingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	walks = 0
	dir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:      liveDB,
		StagingRoot: existingRoot,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(live, existing explicit root): %v", err)
	}
	cleanup()
	if dir == "" {
		t.Fatal("expected non-empty stage dir")
	}
	if walks != 2 {
		t.Fatalf("live existing explicit root descendant walks = %d, want 2", walks)
	}

	// 2. Default temp root on live DB (checkpointed): 2 walks (down from 3).
	walks = 0
	dir, cleanup, err = StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB: liveDB,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(live, default temp root): %v", err)
	}
	cleanup()
	if dir == "" {
		t.Fatal("expected non-empty stage dir")
	}
	if walks != 2 {
		t.Fatalf("live default temp root descendant walks = %d, want 2", walks)
	}

	// 3. Newly created explicit staging root (len(tail) > 0) on live DB
	// (checkpointed): 3 walks (1 pre-checkpoint + 1 pre-Mkdir + 1 post-Mkdir,
	// down from 5).
	newRoot := filepath.Join(base, "stage-new", "nested")
	walks = 0
	dir, cleanup, err = StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:      liveDB,
		StagingRoot: newRoot,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(live, new explicit root): %v", err)
	}
	cleanup()
	if dir == "" {
		t.Fatal("expected non-empty stage dir")
	}
	if walks != 3 {
		t.Fatalf("live new explicit root descendant walks = %d, want 3", walks)
	}

	// 4. Bind-mount alias of a DB descendant injected during Checkpoint MUST
	// still be rejected by post-checkpoint revalidation.
	aliasDuringCheckpointRoot := filepath.Join(base, "stage-alias-after-checkpoint")
	if err := os.MkdirAll(aliasDuringCheckpointRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	aliasInfo, err := os.Stat(aliasDuringCheckpointRoot)
	if err != nil {
		t.Fatal(err)
	}
	aliasActive := false
	origSameFile := sameFileFunc
	sameFileFunc = func(a, b os.FileInfo) bool {
		if aliasActive && ((origSameFile(a, descInfo) && origSameFile(b, aliasInfo)) || (origSameFile(a, aliasInfo) && origSameFile(b, descInfo))) {
			return true
		}
		return origSameFile(a, b)
	}
	t.Cleanup(func() { sameFileFunc = origSameFile })

	wrappedDB := &checkpointHookStageLiveDB{
		StageLiveDB: liveDB,
		onCheckpoint: func() {
			aliasActive = true
		},
	}
	walks = 0
	_, cleanup, err = StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:      wrappedDB,
		StagingRoot: aliasDuringCheckpointRoot,
	})
	if cleanup != nil {
		cleanup()
	}
	if err == nil {
		t.Fatal("expected bind-mount alias injected during Checkpoint to be rejected")
	}
	if !strings.Contains(err.Error(), "must not be equal to or inside source database directory") {
		t.Fatalf("unexpected error for checkpoint-injected bind-mount alias: %v", err)
	}
	if walks != 2 {
		t.Fatalf("checkpoint-injected alias descendant walks = %d, want 2", walks)
	}
	aliasActive = false

	// 5. Pre-existing bind-mount alias of a DB descendant MUST be rejected
	// before checkpointing (1 walk).
	aliasActive = true
	walks = 0
	checkpointCalled := false
	wrappedDB.onCheckpoint = func() {
		checkpointCalled = true
	}
	_, cleanup, err = StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:      wrappedDB,
		StagingRoot: aliasDuringCheckpointRoot,
	})
	if cleanup != nil {
		cleanup()
	}
	if err == nil {
		t.Fatal("expected pre-existing bind-mount alias to be rejected")
	}
	if !strings.Contains(err.Error(), "must not be equal to or inside source database directory") {
		t.Fatalf("unexpected error for pre-existing bind-mount alias: %v", err)
	}
	if checkpointCalled {
		t.Fatal("expected pre-existing bind-mount alias to fail before Checkpoint")
	}
	if walks != 1 {
		t.Fatalf("pre-existing alias descendant walks = %d, want 1", walks)
	}
	aliasActive = false

	// 6. Existing explicit staging root on closed DB (!checkpointed): 1 walk
	// (down from 5).
	if err := liveDB.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	walks = 0
	dir, cleanup, err = StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: existingRoot,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(closed, existing explicit root): %v", err)
	}
	cleanup()
	if dir == "" {
		t.Fatal("expected non-empty stage dir")
	}
	if walks != 1 {
		t.Fatalf("closed existing explicit root descendant walks = %d, want 1", walks)
	}
}

func TestStageSnapshot_ExcludesLeafPackCopyScratchDir(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")

	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	if err := d.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.SetSync([]byte("k2"), bytes.Repeat([]byte("payload-"), 64)); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	// Measure baseline staged snapshot size without unpublished leaf-pack scratch.
	baseStage, baseCleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:      d,
		StagingRoot: filepath.Join(base, "stage-base"),
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir(baseline): %v", err)
	}
	var baseSize int64
	if walkErr := filepath.WalkDir(baseStage, func(p string, entry fs.DirEntry, wErr error) error {
		if wErr != nil {
			return wErr
		}
		if entry.IsDir() {
			return nil
		}
		info, infoErr := entry.Info()
		if infoErr != nil {
			return infoErr
		}
		baseSize += info.Size()
		return nil
	}); walkErr != nil {
		baseCleanup()
		t.Fatalf("walk baseline stage: %v", walkErr)
	}
	baseCleanup()
	if baseSize <= 0 {
		t.Fatalf("expected positive baseline snapshot size, got %d", baseSize)
	}

	// Create an unpublished engine leaf-pack scratch subtree directly under
	// leaf_vlog/ with a .log file much larger than MaxBytes headroom.
	const scratchLogSize = 4 << 20
	packDir := filepath.Join(dbDir, "leaf_vlog", ".leaf-pack-copy-12345")
	packLeafDir := filepath.Join(packDir, "leaf_vlog")
	if err := os.MkdirAll(packLeafDir, 0o700); err != nil {
		t.Fatal(err)
	}
	scratchLogPath := filepath.Join(packLeafDir, "value-l255-999999.log")
	if err := os.WriteFile(scratchLogPath, bytes.Repeat([]byte("x"), scratchLogSize), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(packDir, "scratch.meta"), bytes.Repeat([]byte("m"), 4096), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. StageSnapshotDir with tight MaxBytes (enough for copy + durable-root
	// rebind, strictly smaller than scratchLogSize) must succeed and omit the
	// entire .leaf-pack-copy-* subtree.
	tightMaxBytes := baseSize*3 + 64<<10
	if tightMaxBytes >= scratchLogSize {
		t.Fatalf("unexpected tightMaxBytes=%d >= scratchLogSize=%d", tightMaxBytes, scratchLogSize)
	}
	stagedDir, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		LiveDB:      d,
		StagingRoot: filepath.Join(base, "stage-with-scratch"),
		MaxBytes:    tightMaxBytes,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir with unpublished leaf-pack scratch failed (MaxBytes=%d): %v", tightMaxBytes, err)
	}
	defer cleanup()
	if _, statErr := os.Lstat(filepath.Join(stagedDir, "leaf_vlog", ".leaf-pack-copy-12345")); !os.IsNotExist(statErr) {
		t.Fatalf("expected .leaf-pack-copy-12345 excluded from staged snapshot, statErr=%v", statErr)
	}

	// 2. Mutating and removing the unpublished leaf-pack scratch between
	// pre-copy and post-copy inventory passes must succeed in a single pass
	// without triggering spurious source-changed retries.
	singlePassDst := filepath.Join(base, "single-pass-dst")
	if err := os.MkdirAll(singlePassDst, 0o700); err != nil {
		t.Fatal(err)
	}
	hookRan := false
	if err := populateSnapshotStageOnceWithHook(ctx, dbDir, singlePassDst, func() {
		hookRan = true
		_ = os.WriteFile(scratchLogPath, []byte("mutated-in-flight"), 0o600)
		_ = os.RemoveAll(packDir)
	}); err != nil {
		t.Fatalf("populateSnapshotStageOnceWithHook with mutating leaf-pack scratch: %v", err)
	}
	if !hookRan {
		t.Fatal("expected beforeCopyMeta hook to run")
	}

	// 3. A symlink at leaf_vlog/.leaf-pack-copy-* must STILL be rejected.
	if runtime.GOOS != "windows" {
		outside := filepath.Join(base, "outside")
		if err := os.MkdirAll(outside, 0o700); err != nil {
			t.Fatal(err)
		}
		symPath := filepath.Join(dbDir, "leaf_vlog", ".leaf-pack-copy-sym")
		if err := os.Symlink(outside, symPath); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(symPath) })
		_, symCleanup, symErr := StageSnapshotDir(ctx, dbDir, StageDirOptions{
			LiveDB:      d,
			StagingRoot: filepath.Join(base, "stage-sym"),
		})
		if symCleanup != nil {
			symCleanup()
		}
		if !errors.Is(symErr, errSnapshotSymlink) {
			t.Fatalf("expected errSnapshotSymlink for symlink at leaf_vlog/.leaf-pack-copy-sym, got %v", symErr)
		}
	}
}

func TestStageSnapshot_LocklessRollbackFailureReturnsRetryCleanup(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")

	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	if err := d.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	origLstat := stageDirLstatFunc
	origRmEmpty := removeEmptyStageDirInRootFunc
	t.Cleanup(func() {
		stageDirLstatFunc = origLstat
		removeEmptyStageDirInRootFunc = origRmEmpty
	})

	lstatErr := errors.New("injected post-alloc stage lstat failure")
	rmErr := errors.New("injected lockless rollback remove failure")
	var leftoverStageDir string
	failStageLstat := true
	failRollbackRemove := true

	stageDirLstatFunc = func(p string) (os.FileInfo, error) {
		if failStageLstat && strings.HasPrefix(filepath.Base(p), snapshotStageDirPrefix) {
			failStageLstat = false
			leftoverStageDir = p
			return nil, lstatErr
		}
		return origLstat(p)
	}
	removeEmptyStageDirInRootFunc = func(root *os.Root, name string) error {
		if failRollbackRemove && strings.HasPrefix(name, snapshotStageDirPrefix) {
			failRollbackRemove = false
			return rmErr
		}
		return origRmEmpty(root, name)
	}

	var cleanupErrs []error
	// Use os.TempDir() so StageSnapshotDir allocates a lockless stage directory.
	staged, retryCleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: os.TempDir(),
		LiveDB:      d,
		OnCleanupError: func(e error) {
			cleanupErrs = append(cleanupErrs, e)
		},
	})
	if !errors.Is(err, lstatErr) {
		if retryCleanup != nil {
			retryCleanup()
		}
		t.Fatalf("expected lstatErr from StageSnapshotDir, got staged=%q err=%v", staged, err)
	}
	if retryCleanup == nil {
		t.Fatal("expected non-nil retryCleanup when lockless post-allocation rollback fails")
	}
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], rmErr) {
		retryCleanup()
		t.Fatalf("expected OnCleanupError called with rmErr, got %v", cleanupErrs)
	}
	if leftoverStageDir == "" {
		retryCleanup()
		t.Fatal("expected leftoverStageDir to be captured")
	}
	if _, statErr := os.Lstat(leftoverStageDir); statErr != nil {
		retryCleanup()
		t.Fatalf("expected leftover stage dir %q present before retry, statErr=%v", leftoverStageDir, statErr)
	}

	// Retrying after the transient removal failure clears removes the stage dir.
	retryCleanup()
	if len(cleanupErrs) != 1 {
		t.Fatalf("expected retryCleanup to succeed cleanly, got %v", cleanupErrs)
	}
	if _, statErr := os.Lstat(leftoverStageDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected leftover stage dir %q removed on retry, statErr=%v", leftoverStageDir, statErr)
	}
}

func TestStageSnapshot_EncryptionKeyRing(t *testing.T) {
	ctx := context.Background()
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	var goodKey, wrongKey [crypto.AES256KeySize]byte
	for i := range goodKey {
		goodKey[i] = byte(0x31 ^ i)
		wrongKey[i] = byte(0x9a ^ i)
	}
	goodKR, err := crypto.NewSingleKeyRing(1, goodKey[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing(good): %v", err)
	}
	wrongKR, err := crypto.NewSingleKeyRing(1, wrongKey[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing(wrong): %v", err)
	}
	otherIDKR, err := crypto.NewSingleKeyRing(2, wrongKey[:])
	if err != nil {
		t.Fatalf("NewSingleKeyRing(otherID): %v", err)
	}

	openEncryptedStageAndCheck := func(t *testing.T, stageDir string, wantKey, wantVal []byte) {
		t.Helper()
		if _, err := os.Lstat(filepath.Join(stageDir, snapshotStageLockFileName)); !os.IsNotExist(err) {
			t.Fatalf("expected no LOCK file left in stageDir %q, stat err=%v", stageDir, err)
		}
		roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, stageDir)
		roOpts.ReadOnly = true
		roOpts.EncryptionKeyRing = goodKR
		ro, openErr := treedb.Open(roOpts)
		if openErr != nil {
			t.Fatalf("open staged encrypted copy: %v", openErr)
		}
		defer func() { _ = ro.Close() }()
		got, getErr := ro.Get(wantKey)
		if getErr != nil {
			t.Fatalf("Get(%q): %v", wantKey, getErr)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("decrypted value mismatch: got %d bytes, want %d bytes", len(got), len(wantVal))
		}
	}

	t.Run("live_encrypted_store", func(t *testing.T) {
		requireSnapshotStagingSupported(t)
		encDir := filepath.Join(t.TempDir(), "live-enc")
		encOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
		encOpts.EncryptionKeyRing = goodKR
		encOpts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(encOpts)
		if err != nil {
			t.Fatalf("treedb.Open(encrypted): %v", err)
		}
		defer func() { _ = d.Close() }()
		wantVal := bytes.Repeat([]byte("enc-live-secret-"), 24)
		if err := d.SetSync([]byte("k1"), wantVal); err != nil {
			t.Fatalf("SetSync: %v", err)
		}

		// Valid keyring succeeds with no LOCK left behind and readable staged copy.
		okDir, okCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
			StagingRoot:       stagingRoot,
			LiveDB:            d,
			EncryptionKeyRing: goodKR,
		})
		if err != nil {
			t.Fatalf("StageSnapshotDir(valid EncryptionKeyRing): %v", err)
		}
		openEncryptedStageAndCheck(t, okDir, []byte("k1"), wantVal)
		okCleanup()

		// Wrong keyring (both AEAD mismatch and missing key ID) fails closed on
		// attempt 1 without retrying across maxLiveSnapshotStageAttempts.
		for _, tc := range []struct {
			name string
			kr   EncryptionKeyRing
		}{
			{name: "wrong_key_material", kr: wrongKR},
			{name: "wrong_key_id", kr: otherIDKR},
		} {
			t.Run(tc.name, func(t *testing.T) {
				attempts := 0
				origHook := liveSnapshotStageAttemptHook
				liveSnapshotStageAttemptHook = func(int) func() {
					attempts++
					return nil
				}
				defer func() { liveSnapshotStageAttemptHook = origHook }()

				badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
					StagingRoot:       stagingRoot,
					LiveDB:            d,
					EncryptionKeyRing: tc.kr,
				})
				if err == nil {
					badCleanup()
					t.Fatalf("expected failure with %s, got dir=%q", tc.name, badDir)
				}
				if attempts != 1 {
					t.Fatalf("expected permanent encryption error to stop on attempt 1, got attempts=%d (err=%v)", attempts, err)
				}
			})
		}

		// File-backed keyring returning os.ErrNotExist (*os.PathError) must be
		// treated as a permanent error (attempt count == 1, preserving os.ErrNotExist).
		t.Run("enoent_from_keyring_not_retried", func(t *testing.T) {
			attempts := 0
			origHook := liveSnapshotStageAttemptHook
			liveSnapshotStageAttemptHook = func(int) func() {
				attempts++
				return nil
			}
			defer func() { liveSnapshotStageAttemptHook = origHook }()

			enoentKR := enoentTestKeyRing{
				active: goodKR,
				err:    &os.PathError{Op: "open", Path: "/nonexistent/key", Err: os.ErrNotExist},
			}
			badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
				StagingRoot:       stagingRoot,
				LiveDB:            d,
				EncryptionKeyRing: enoentKR,
			})
			if err == nil {
				badCleanup()
				t.Fatalf("expected failure with enoentTestKeyRing, got dir=%q", badDir)
			}
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected error matching os.ErrNotExist, got %v", err)
			}
			if attempts != 1 {
				t.Fatalf("expected keyring os.ErrNotExist to stop on attempt 1, got attempts=%d (err=%v)", attempts, err)
			}
		})

		// Nil keyring without VerifySnapshot still fails closed with crypto.ErrMissingKeyRing.
		if badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
		}); err == nil {
			badCleanup()
			t.Fatalf("expected nil keyring to fail closed, got dir=%q", badDir)
		} else if !errors.Is(err, crypto.ErrMissingKeyRing) {
			t.Fatalf("expected crypto.ErrMissingKeyRing, got %v", err)
		}
	})

	t.Run("private_closed_encrypted_store", func(t *testing.T) {
		requireSnapshotStagingSupported(t)
		for _, removeLock := range []bool{false, true} {
			subName := "with_lock"
			if removeLock {
				subName = "without_lock"
			}
			t.Run(subName, func(t *testing.T) {
				encDir := filepath.Join(t.TempDir(), "closed-enc-"+subName)
				encOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
				encOpts.EncryptionKeyRing = goodKR
				encOpts.ValueLog.PointerThreshold = 64
				d, err := treedb.Open(encOpts)
				if err != nil {
					t.Fatalf("treedb.Open: %v", err)
				}
				wantVal := bytes.Repeat([]byte("closed-enc-secret-"), 24)
				if err := d.SetSync([]byte("k2"), wantVal); err != nil {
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
				if removeLock {
					_ = os.Remove(filepath.Join(encDir, snapshotStageLockFileName))
					_ = os.RemoveAll(filepath.Join(encDir, "wal"))
				}

				okDir, okCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
					StagingRoot:       stagingRoot,
					PrivateClosed:     true,
					EncryptionKeyRing: goodKR,
				})
				if err != nil {
					t.Fatalf("StageSnapshotDir(PrivateClosed valid keyring): %v", err)
				}
				openEncryptedStageAndCheck(t, okDir, []byte("k2"), wantVal)
				okCleanup()

				if badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
					StagingRoot:       stagingRoot,
					PrivateClosed:     true,
					EncryptionKeyRing: wrongKR,
				}); err == nil {
					badCleanup()
					t.Fatalf("expected PrivateClosed wrong keyring to fail closed, got dir=%q", badDir)
				}

				// Shared-source PrepareSnapshot path (when unlocked LOCK exists):
				// ENOENT from KeyByID with a path ending in index.db or LOCK must
				// short-circuit immediately as a permanent keyring error without
				// retrying or falling back to PrivateClosed lockless staging.
				if !removeLock {
					for _, keyPath := range []string{"/keys/index.db", "/keys/LOCK"} {
						t.Run("shared_source_enoent_"+filepath.Base(keyPath), func(t *testing.T) {
							var keyCalls int
							enoentKR := &countingEnoentTestKeyRing{
								active: goodKR,
								err:    &os.PathError{Op: "open", Path: keyPath, Err: os.ErrNotExist},
								calls:  &keyCalls,
							}
							badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
								StagingRoot:       stagingRoot,
								PrivateClosed:     true,
								EncryptionKeyRing: enoentKR,
							})
							if err == nil {
								badCleanup()
								t.Fatalf("expected shared-source ENOENT(%q) to fail closed, got dir=%q", keyPath, badDir)
							}
							if !errors.Is(err, os.ErrNotExist) {
								t.Fatalf("expected os.ErrNotExist for %q, got %v", keyPath, err)
							}
							if keyCalls != 1 {
								t.Fatalf("expected 1 KeyByID call (no retry or fallback) for %q, got %d (err=%v)", keyPath, keyCalls, err)
							}
						})
					}
				}
			})
		}
	})

	t.Run("both_keyring_and_verify_snapshot_runs_keyed_first_and_lock_free", func(t *testing.T) {
		requireSnapshotStagingSupported(t)
		encDir := filepath.Join(t.TempDir(), "both-enc")
		encOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
		encOpts.EncryptionKeyRing = goodKR
		encOpts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(encOpts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = d.Close() }()
		if err := d.SetSync([]byte("k3"), bytes.Repeat([]byte("both-"), 32)); err != nil {
			t.Fatalf("SetSync: %v", err)
		}

		// Wrong keyring must fail in keyed PrepareSnapshot BEFORE VerifySnapshot runs.
		verifyCalls := 0
		if badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
			StagingRoot:       stagingRoot,
			LiveDB:            d,
			EncryptionKeyRing: wrongKR,
			VerifySnapshot: func(context.Context, string) error {
				verifyCalls++
				return nil
			},
		}); err == nil {
			badCleanup()
			t.Fatalf("expected wrong keyring to fail before VerifySnapshot, got dir=%q", badDir)
		}
		if verifyCalls != 0 {
			t.Fatalf("expected VerifySnapshot NOT called when keyed verification failed, got %d calls", verifyCalls)
		}

		// Valid keyring runs keyed PrepareSnapshot first, removes temporary LOCK,
		// and then invokes VerifySnapshot on the lock-free stageDir.
		sawLockInCallback := false
		okDir, okCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
			StagingRoot:       stagingRoot,
			LiveDB:            d,
			EncryptionKeyRing: goodKR,
			VerifySnapshot: func(_ context.Context, stageDir string) error {
				verifyCalls++
				if _, statErr := os.Lstat(filepath.Join(stageDir, snapshotStageLockFileName)); !os.IsNotExist(statErr) {
					sawLockInCallback = true
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("StageSnapshotDir(both valid keyring + VerifySnapshot): %v", err)
		}
		defer okCleanup()
		if verifyCalls != 1 {
			t.Fatalf("expected VerifySnapshot called once, got %d", verifyCalls)
		}
		if sawLockInCallback {
			t.Fatalf("expected temporary LOCK removed before VerifySnapshot callback ran")
		}
		if _, err := os.Lstat(filepath.Join(okDir, snapshotStageLockFileName)); !os.IsNotExist(err) {
			t.Fatalf("expected no LOCK file in %q after completion, err=%v", okDir, err)
		}
	})

	t.Run("closed_non_private_with_keyring_fails_closed", func(t *testing.T) {
		encDir := filepath.Join(t.TempDir(), "closed-nonprivate-enc")
		encOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
		encOpts.EncryptionKeyRing = goodKR
		d, err := treedb.Open(encOpts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		if err := d.SetSync([]byte("k4"), []byte("v4")); err != nil {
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

		badDir, badCleanup, err := StageSnapshotDir(ctx, encDir, StageDirOptions{
			StagingRoot:       stagingRoot,
			EncryptionKeyRing: goodKR,
		})
		if err == nil {
			badCleanup()
			t.Fatalf("expected closed non-PrivateClosed staging with EncryptionKeyRing to fail closed, got dir=%q", badDir)
		}
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("expected errors.ErrUnsupported, got %v", err)
		}
	})
}

type enoentTestKeyRing struct {
	active EncryptionKeyRing
	err    error
}

func (k enoentTestKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	return k.active.ActiveKey()
}

func (k enoentTestKeyRing) KeyByID(uint32) (cipher.AEAD, error) {
	return nil, k.err
}

type countingEnoentTestKeyRing struct {
	active EncryptionKeyRing
	err    error
	calls  *int
}

func (k *countingEnoentTestKeyRing) ActiveKey() (uint32, cipher.AEAD) {
	return k.active.ActiveKey()
}

func (k *countingEnoentTestKeyRing) KeyByID(uint32) (cipher.AEAD, error) {
	if k.calls != nil {
		*k.calls++
	}
	return nil, k.err
}

func TestSweepStaleSnapshotStageDirsStatus_BusyReportsTrue(t *testing.T) {
	if !stageDirLockSupported {
		t.Skip("staging-root flock is not supported on this platform")
	}
	ctx := context.Background()
	stagingRoot := filepath.Join(t.TempDir(), "busy-sweep-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	rootHandle, err := os.OpenRoot(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer rootHandle.Close()

	// Hold the staging-root lock exclusively so SweepStaleSnapshotStageDirsStatus
	// skips scanning and reports busy=true.
	release, acquired, err := acquireStagingRootLockInRoot(ctx, rootHandle, true)
	if err != nil || !acquired {
		t.Fatalf("acquireStagingRootLockInRoot: acquired=%v err=%v", acquired, err)
	}
	removed, busy, err := SweepStaleSnapshotStageDirsStatus(stagingRoot)
	if err != nil || removed != 0 || !busy {
		release()
		t.Fatalf("SweepStaleSnapshotStageDirsStatus(locked) = (%d, %v, %v), want (0, true, nil)", removed, busy, err)
	}
	release()

	removed, busy, err = SweepStaleSnapshotStageDirsStatus(stagingRoot)
	if err != nil || removed != 0 || busy {
		t.Fatalf("SweepStaleSnapshotStageDirsStatus(unlocked) = (%d, %v, %v), want (0, false, nil)", removed, busy, err)
	}
}
