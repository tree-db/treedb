//go:build linux || darwin

package objstore

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func writeStageOwnerMarker(t *testing.T, dir string) string {
	t.Helper()
	_, _, unlock, err := acquireStageDirLock(dir)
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
	_, _, unlockActive, err := acquireStageDirLock(activeDir)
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

func TestStageSnapshot_RootLockSharedWaitHonorsContext(t *testing.T) {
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
	_, _, unlockOrig, err := acquireStageDirLock(reusedPath)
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

func TestSweepStaleSnapshotStageDirs_SymlinkDotDotRootMatchesStagePolicy(t *testing.T) {
	base := t.TempDir()
	// linkDir/sym points to targetParent/targetChild. Passing "linkDir/sym/.."
	// cleans lexically to linkDir (matching StageSnapshotDir), whereas an
	// uncleaned OS lookup would traverse into targetParent.
	linkDir := filepath.Join(base, "link-dir")
	targetParent := filepath.Join(base, "target-parent")
	targetChild := filepath.Join(targetParent, "target-child")
	for _, d := range []string{linkDir, targetChild} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	symPath := filepath.Join(linkDir, "sym")
	if err := os.Symlink(targetChild, symPath); err != nil {
		t.Fatal(err)
	}
	dotDotRoot := symPath + string(filepath.Separator) + ".."

	// Place a marked orphan in linkDir (the cleaned root) and a marked orphan
	// in targetParent (the OS-traversed parent). Sweep must reclaim linkDir's
	// orphan and leave targetParent completely untouched.
	orphanCleaned := filepath.Join(linkDir, "treedb-snap-orphan-cleaned")
	orphanTargetParent := filepath.Join(targetParent, "treedb-snap-orphan-target-parent")
	for _, d := range []string{orphanCleaned, orphanTargetParent} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		writeStageOwnerMarker(t, d)
	}

	// Point TMPDIR at targetParent so an uncleaned os.Stat(dotDotRoot) would
	// falsely treat dotDotRoot as os.TempDir() and skip sweeping linkDir.
	t.Setenv("TMPDIR", targetParent)
	t.Setenv("TMP", targetParent)
	t.Setenv("TEMP", targetParent)

	removed, err := SweepStaleSnapshotStageDirs(dotDotRoot)
	if err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs(%q): %v", dotDotRoot, err)
	}
	if removed != 1 {
		t.Fatalf("SweepStaleSnapshotStageDirs(%q) removed = %d, want 1", dotDotRoot, removed)
	}
	if _, err := os.Stat(orphanCleaned); !os.IsNotExist(err) {
		t.Fatalf("expected %q removed via cleaned root, stat err=%v", orphanCleaned, err)
	}
	if _, err := os.Stat(orphanTargetParent); err != nil {
		t.Fatalf("expected %q in targetParent untouched, stat err=%v", orphanTargetParent, err)
	}
}

func TestSweepStaleSnapshotStageDirs_EmptyShellAndRemoveFailureRetry(t *testing.T) {
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// (a) Injected final os.Remove failure after unlinking nonce restores the
	// nonce proof and preserves the sibling lock so the next sweep succeeds.
	retryDir := filepath.Join(stagingRoot, "treedb-snap-remove-fail")
	if err := os.MkdirAll(filepath.Join(retryDir, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	wantMarker := writeStageOwnerMarker(t, retryDir)
	origRemove := removeStageDirAtFunc
	injectedErr := errors.New("injected rmdir failure")
	removeStageDirAtFunc = func(int, string) error { return injectedErr }
	t.Cleanup(func() { removeStageDirAtFunc = origRemove })

	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if !errors.Is(err, injectedErr) || removed != 0 {
		t.Fatalf("expected (0, injectedErr) on final remove failure, got (%d, %v)", removed, err)
	}
	if gotMarker, readErr := os.ReadFile(stageOwnerLockPath(retryDir)); readErr != nil || string(gotMarker) != wantMarker {
		t.Fatalf("expected sibling lock preserved after remove failure, got (%q, %v)", gotMarker, readErr)
	}
	rootEntries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	var reapDirFound string
	for _, entry := range rootEntries {
		if strings.HasPrefix(entry.Name(), stageReapDirPrefix) && !strings.HasSuffix(entry.Name(), stageReapOwnerSuffix) {
			reapDirFound = filepath.Join(stagingRoot, entry.Name())
			break
		}
	}
	if reapDirFound == "" {
		t.Fatal("expected quarantined .treedb-reap-* directory retained after final remove failure")
	}
	if _, statErr := os.Lstat(stageReapOwnerPath(reapDirFound)); statErr != nil {
		t.Fatalf("expected .owner record preserved alongside quarantine dir, lstat err=%v", statErr)
	}
	if _, statErr := os.Lstat(filepath.Join(reapDirFound, "stage", stageNonceFileName)); statErr != nil {
		t.Fatalf("expected nonce file restored inside quarantined stage dir after final remove failure, lstat err=%v", statErr)
	}

	removeStageDirAtFunc = origRemove
	removed, err = SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil || removed != 1 {
		t.Fatalf("expected retry sweep to reclaim quarantined retryDir (1, nil), got (%d, %v)", removed, err)
	}
	for _, gone := range []string{retryDir, reapDirFound, stageReapOwnerPath(reapDirFound), stageOwnerLockPath(retryDir)} {
		if _, statErr := os.Stat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed on retry sweep, stat err=%v", gone, statErr)
		}
	}

	// (b) Non-empty directory with matching dev:ino and missing nonce MUST be preserved.
	const staleNonce = "0123456789abcdef0123456789abcdef"
	nonEmptyDir := filepath.Join(stagingRoot, "treedb-snap-nonempty-no-nonce")
	if err := os.MkdirAll(nonEmptyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	neInfo, err := os.Lstat(nonEmptyDir)
	if err != nil {
		t.Fatal(err)
	}
	neMarker, ok := formatStageOwnerMarker(neInfo, staleNonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(stageOwnerLockPath(nonEmptyDir), []byte(neMarker), 0o600); err != nil {
		t.Fatal(err)
	}
	keepFile := filepath.Join(nonEmptyDir, "precious.txt")
	if err := os.WriteFile(keepFile, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	// (c) Even a strictly empty directory with matching dev:ino and missing
	// nonce MUST be preserved because SweepStaleSnapshotStageDirs requires
	// matching nonce proof before removing any directory.
	emptyShell := filepath.Join(stagingRoot, "treedb-snap-empty-shell")
	if err := os.MkdirAll(emptyShell, 0o700); err != nil {
		t.Fatal(err)
	}
	esInfo, err := os.Lstat(emptyShell)
	if err != nil {
		t.Fatal(err)
	}
	esMarker, ok := formatStageOwnerMarker(esInfo, staleNonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(stageOwnerLockPath(emptyShell), []byte(esMarker), 0o600); err != nil {
		t.Fatal(err)
	}

	removed, err = SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil || removed != 0 {
		t.Fatalf("expected sweep to preserve nonce-less empty and non-empty dirs (0, nil), got (%d, %v)", removed, err)
	}
	if _, statErr := os.Stat(emptyShell); statErr != nil {
		t.Fatalf("expected nonce-less empty shell preserved, stat err=%v", statErr)
	}
	if _, statErr := os.Stat(stageOwnerLockPath(emptyShell)); statErr != nil {
		t.Fatalf("expected nonce-less empty shell lock preserved, stat err=%v", statErr)
	}
	if got, readErr := os.ReadFile(keepFile); readErr != nil || string(got) != "keep" {
		t.Fatalf("expected non-empty dir preserved, got=(%q, %v)", got, readErr)
	}
}

func TestSweepStaleSnapshotStageDirs_SymlinkStageAndFIFONonceAndBoundRetry(t *testing.T) {
	base := t.TempDir()
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// (a) removeStageDirContentsThenDir must never follow a symlink at stageDir.
	realTarget := filepath.Join(base, "real-target")
	if err := os.MkdirAll(realTarget, 0o700); err != nil {
		t.Fatal(err)
	}
	targetInfo, err := os.Lstat(realTarget)
	if err != nil {
		t.Fatal(err)
	}
	nonce, _, unlock, err := acquireStageDirLock(realTarget)
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	keepTarget := filepath.Join(realTarget, "keep.txt")
	if err := os.WriteFile(keepTarget, []byte("precious"), 0o600); err != nil {
		t.Fatal(err)
	}
	symStage := filepath.Join(stagingRoot, "treedb-snap-symlink-stage")
	if err := os.Symlink(realTarget, symStage); err != nil {
		t.Fatal(err)
	}
	removed, err := removeStageDirContentsThenDir(symStage, targetInfo, nonce, nil)
	if err != nil || removed {
		t.Fatalf("expected symlink stage untouched (false, nil), got (%t, %v)", removed, err)
	}
	if got, readErr := os.ReadFile(keepTarget); readErr != nil || string(got) != "precious" {
		t.Fatalf("symlink target disturbed: got=(%q, %v)", got, readErr)
	}

	// (b) A FIFO at .treedb-stage-nonce must never block and must be rejected.
	fifoStage := filepath.Join(stagingRoot, "treedb-snap-fifo-nonce")
	if err := os.MkdirAll(fifoStage, 0o700); err != nil {
		t.Fatal(err)
	}
	fifoInfo, err := os.Lstat(fifoStage)
	if err != nil {
		t.Fatal(err)
	}
	const staleNonce = "0123456789abcdef0123456789abcdef"
	fifoMarker, ok := formatStageOwnerMarker(fifoInfo, staleNonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(stageOwnerLockPath(fifoStage), []byte(fifoMarker), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(fifoStage, stageNonceFileName), 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	done := make(chan struct{})
	var swept int
	var sweepErr error
	go func() {
		swept, sweepErr = SweepStaleSnapshotStageDirs(stagingRoot)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("SweepStaleSnapshotStageDirs blocked on FIFO .treedb-stage-nonce")
	}
	if sweepErr != nil || swept != 0 {
		t.Fatalf("expected FIFO nonce stage skipped (0, nil), got (%d, %v)", swept, sweepErr)
	}
	if _, statErr := os.Lstat(fifoStage); statErr != nil {
		t.Fatalf("expected FIFO stage dir preserved, lstat err=%v", statErr)
	}

	// (c) clearDirContentsBound fails closed if the directory is swapped.
	origRetry := filepath.Join(base, "retry-orig")
	if err := os.MkdirAll(origRetry, 0o700); err != nil {
		t.Fatal(err)
	}
	origInfo, err := os.Lstat(origRetry)
	if err != nil {
		t.Fatal(err)
	}
	movedRetry := origRetry + ".moved"
	if err := os.Rename(origRetry, movedRetry); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(origRetry, 0o700); err != nil {
		t.Fatal(err)
	}
	replacementKeep := filepath.Join(origRetry, "keep-replacement.txt")
	if err := os.WriteFile(replacementKeep, []byte("stay"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := clearDirContentsBound(origRetry, origInfo); err == nil {
		t.Fatal("expected clearDirContentsBound to fail when directory identity changed")
	}
	if got, readErr := os.ReadFile(replacementKeep); readErr != nil || string(got) != "stay" {
		t.Fatalf("replacement dir content disturbed by clearDirContentsBound: got=(%q, %v)", got, readErr)
	}

	// (d) StageSnapshotDir with an explicit StagingRoot treats a nonexistent
	// os.TempDir() as non-matching, while still failing closed on non-ENOENT
	// stat errors (such as ENOTDIR when TMPDIR traverses a regular file).
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()
	notDirFile := filepath.Join(base, "tmp-not-a-dir")
	if err := os.WriteFile(notDirFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	badTmp := filepath.Join(notDirFile, "child")
	t.Setenv("TMPDIR", badTmp)
	t.Setenv("TMP", badTmp)
	t.Setenv("TEMP", badTmp)
	if dir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	}); err == nil {
		cleanup()
		t.Fatalf("expected error when os.TempDir() fails stat with ENOTDIR, got dir=%q", dir)
	}
}

func TestStageSnapshot_RejectsWriteOnlyMode0300Root(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0300 does not block O_RDONLY open as root")
	}
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	root0300 := filepath.Join(base, "write-only-root")
	if err := os.MkdirAll(root0300, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(root0300, 0o700)
	})

	if dir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: root0300,
		LiveDB:      d,
	}); err == nil {
		cleanup()
		t.Fatalf("expected error for mode-0300 staging root, got dir=%q", dir)
	} else if !strings.Contains(err.Error(), "readable for cleanup") {
		t.Fatalf("expected readable-for-cleanup error, got %v", err)
	}
	if err := os.Chmod(root0300, 0o700); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(root0300)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected no lockfiles or stage dirs created under mode-0300 root, got %d entries", len(entries))
	}
}

func TestStageSnapshot_LockCollisionDoesNotOverwriteExistingOwnerFile(t *testing.T) {
	base := t.TempDir()
	stageDir := filepath.Join(base, "treedb-snap-collision")
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	lockPath := stageOwnerLockPath(stageDir)
	const existing = "pre-existing-owner-sentinel\n"
	if err := os.WriteFile(lockPath, []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, unlock, err := acquireStageDirLock(stageDir); err == nil {
		unlock()
		t.Fatal("expected acquireStageDirLock to fail on pre-existing sibling lock file")
	} else if !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist, got %v", err)
	}
	got, err := os.ReadFile(lockPath)
	if err != nil || string(got) != existing {
		t.Fatalf("existing sibling lock file modified: got=(%q, %v), want %q", got, err, existing)
	}
}

func TestStageSnapshot_QuarantineDetectsSwapBeforeFinalRemoval(t *testing.T) {
	base := t.TempDir()
	stageDir := filepath.Join(base, "treedb-snap-race")
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(stageDir)
	if err != nil {
		t.Fatal(err)
	}
	nonce, _, unlock, err := acquireStageDirLock(stageDir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	unrelatedDir := filepath.Join(base, "unrelated-moved")
	if err := os.MkdirAll(unrelatedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	unrelatedKeep := filepath.Join(unrelatedDir, "keep.txt")
	if err := os.WriteFile(unrelatedKeep, []byte("precious"), 0o600); err != nil {
		t.Fatal(err)
	}

	origHook := beforeFinalReapMove
	beforeFinalReapMove = func(int, string) {
		_ = os.Rename(stageDir, stageDir+".orig")
		_ = os.Rename(unrelatedDir, stageDir)
	}
	t.Cleanup(func() {
		beforeFinalReapMove = origHook
		_ = os.RemoveAll(stageDir + ".orig")
	})

	removed, rmErr := removeStageDirContentsThenDir(stageDir, stageInfo, nonce, nil)
	if rmErr == nil || removed {
		t.Fatalf("expected swap failure (false, non-nil), got (%t, %v)", removed, rmErr)
	}
	if runtime.GOOS == "linux" || runtime.GOOS == "darwin" {
		if !strings.Contains(rmErr.Error(), "restored unrelated entry") {
			t.Fatalf("expected vacant swap error to confirm atomic restore, got %v", rmErr)
		}
		got, readErr := os.ReadFile(filepath.Join(stageDir, "keep.txt"))
		if readErr != nil || string(got) != "precious" {
			t.Fatalf("expected swapped-in directory restored to %q: got=%q err=%v", stageDir, got, readErr)
		}
		entries, _ := os.ReadDir(base)
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), stageReapDirPrefix) {
				t.Fatalf("expected quarantine artifact %q cleaned up after atomic restore", e.Name())
			}
		}
	} else {
		if !strings.Contains(rmErr.Error(), "quarantined at") {
			t.Fatalf("expected swap error to report quarantine location, got %v", rmErr)
		}
		found := false
		entries, _ := os.ReadDir(base)
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), stageReapDirPrefix) && !strings.HasSuffix(e.Name(), stageReapOwnerSuffix) {
				if got, readErr := os.ReadFile(filepath.Join(base, e.Name(), "stage", "keep.txt")); readErr == nil && string(got) == "precious" {
					found = true
					break
				}
			}
		}
		if !found {
			t.Fatal("unrelated directory disturbed or lost during swap race")
		}
	}

	// Subcase: when a third directory occupies stageDir before the atomic
	// no-replace restore, preserve both the occupant and the quarantined entry.
	stageDir2, err := os.MkdirTemp(base, "stage-swap-occupied-*")
	if err != nil {
		t.Fatal(err)
	}
	stageInfo2, err := os.Lstat(stageDir2)
	if err != nil {
		t.Fatal(err)
	}
	nonce2, _, unlock2, err := acquireStageDirLock(stageDir2)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock2()
	unrelatedDir2 := filepath.Join(base, "unrelated-moved-2")
	if err := os.MkdirAll(unrelatedDir2, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unrelatedDir2, "keep.txt"), []byte("quarantine-precious"), 0o600); err != nil {
		t.Fatal(err)
	}
	thirdDir := filepath.Join(base, "third-occupant")
	if err := os.MkdirAll(thirdDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(thirdDir, "occupant.txt"), []byte("keep-occupant"), 0o600); err != nil {
		t.Fatal(err)
	}
	beforeFinalReapMove = func(int, string) {
		_ = os.Rename(stageDir2, stageDir2+".orig")
		_ = os.Rename(unrelatedDir2, stageDir2)
	}
	origAfterHook := afterFinalReapMove
	afterFinalReapMove = func(int, string) {
		_ = os.Rename(thirdDir, stageDir2)
	}
	t.Cleanup(func() {
		afterFinalReapMove = origAfterHook
		_ = os.RemoveAll(stageDir2 + ".orig")
	})

	removed2, rmErr2 := removeStageDirContentsThenDir(stageDir2, stageInfo2, nonce2, nil)
	if rmErr2 == nil || removed2 {
		t.Fatalf("expected occupied swap failure (false, non-nil), got (%t, %v)", removed2, rmErr2)
	}
	if !strings.Contains(rmErr2.Error(), "quarantined at") {
		t.Fatalf("expected occupied swap error to report quarantine location, got %v", rmErr2)
	}
	if got, readErr := os.ReadFile(filepath.Join(stageDir2, "occupant.txt")); readErr != nil || string(got) != "keep-occupant" {
		t.Fatalf("expected third occupant untouched at %q: got=%q err=%v", stageDir2, got, readErr)
	}
	foundQuarantined := false
	entries2, _ := os.ReadDir(base)
	for _, e := range entries2 {
		if strings.HasPrefix(e.Name(), stageReapDirPrefix) && !strings.HasSuffix(e.Name(), stageReapOwnerSuffix) {
			if got, readErr := os.ReadFile(filepath.Join(base, e.Name(), "stage", "keep.txt")); readErr == nil && string(got) == "quarantine-precious" {
				foundQuarantined = true
				break
			}
		}
	}
	if !foundQuarantined {
		t.Fatal("expected displaced directory to remain preserved in quarantine when original path is occupied")
	}
}

func TestStageSnapshot_CleanupRetryableOnLocklessStage(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink as root")
	}
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	tmpRoot := filepath.Join(base, "lockless-tmp")
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", tmpRoot)
	t.Setenv("TMP", tmpRoot)
	t.Setenv("TEMP", tmpRoot)

	var cleanupErrs []error
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		LiveDB:         d,
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}

	roSub := filepath.Join(staged, "ro-sub")
	if err := os.MkdirAll(roSub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(roSub, "payload.txt"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roSub, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(roSub, 0o700)
	})

	// First cleanup fails and reports error; stage remains intact.
	cleanup()
	if len(cleanupErrs) != 1 {
		t.Fatalf("expected 1 reported cleanup error, got %d (%v)", len(cleanupErrs), cleanupErrs)
	}
	if _, statErr := os.Stat(staged); statErr != nil {
		t.Fatalf("expected staged dir to remain after failed first cleanup, stat err=%v", statErr)
	}

	// Restore permissions and retry cleanup: must succeed and remove stage dir.
	if err := os.Chmod(roSub, 0o700); err != nil {
		t.Fatal(err)
	}
	cleanup()
	if _, statErr := os.Stat(staged); !os.IsNotExist(statErr) {
		t.Fatalf("expected retried cleanup to remove %q, stat err=%v", staged, statErr)
	}
	// Third call after completion is a safe no-op.
	cleanup()
	if len(cleanupErrs) != 1 {
		t.Fatalf("expected no additional cleanup errors after success, got %d", len(cleanupErrs))
	}
}

func TestStageSnapshot_FailedStagingReleasesLockForSweep(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// Simulate verification failing AND cleanup encountering a transient rmdir error.
	origRemove := removeStageDirAtFunc
	transientErr := errors.New("transient rmdir failure")
	removeStageDirAtFunc = func(int, string) error { return transientErr }
	t.Cleanup(func() { removeStageDirAtFunc = origRemove })

	var cleanupErrs []error
	verifySentinel := errors.New("verify boom")
	dir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		VerifySnapshot: func(context.Context, string) error { return verifySentinel },
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err == nil || cleanup != nil || dir != "" {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected failed staging return (\"\", nil, err), got (%q, cleanup!=nil:%t, %v)", dir, cleanup != nil, err)
	}
	if !errors.Is(err, verifySentinel) {
		t.Fatalf("expected verifySentinel, got %v", err)
	}
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], transientErr) {
		t.Fatalf("expected 1 transient cleanup error reported, got %v", cleanupErrs)
	}

	// Restore rmdir and confirm SweepStaleSnapshotStageDirs immediately reclaims
	// the failed stage (proving StageSnapshotDir released the owner lock fd).
	removeStageDirAtFunc = origRemove
	removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
	if sweepErr != nil || removed != 1 {
		t.Fatalf("expected sweeper to reclaim failed stage (1, nil), got (%d, %v)", removed, sweepErr)
	}
	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("stagingRoot still contains %q after sweep", entry.Name())
		}
	}
}

func TestStageSnapshot_CleanupRetriesOwnerLockRemoval(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	var cleanupErrs []error
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := filepath.Dir(staged)
	lockPath := stageOwnerLockPath(stageRootDir)

	origRmLock := removeStageOwnerLockFunc
	lockFailErr := errors.New("transient lock unlink failure")
	failOnce := true
	removeStageOwnerLockFunc = func(p string, info os.FileInfo) error {
		if failOnce && p == lockPath {
			failOnce = false
			return lockFailErr
		}
		return origRmLock(p, info)
	}
	t.Cleanup(func() { removeStageOwnerLockFunc = origRmLock })

	// Call 1 removes stageRootDir, fails to unlink .lock, and retains the
	// quarantine wrapper + .owner until .lock removal succeeds.
	cleanup()
	if _, statErr := os.Stat(stageRootDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected stageRootDir removed on call 1, stat err=%v", statErr)
	}
	if _, statErr := os.Stat(lockPath); statErr != nil {
		t.Fatalf("expected .lock still present after failed unlink, stat err=%v", statErr)
	}
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], lockFailErr) {
		t.Fatalf("expected 1 lockFailErr, got %v", cleanupErrs)
	}
	var retainedReap string
	entriesAfter1, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entriesAfter1 {
		if strings.HasPrefix(entry.Name(), stageReapDirPrefix) && !strings.HasSuffix(entry.Name(), stageReapOwnerSuffix) {
			retainedReap = filepath.Join(stagingRoot, entry.Name())
		}
	}
	if retainedReap == "" {
		t.Fatal("expected quarantine wrapper retained while .lock unlink failed")
	}
	if _, statErr := os.Stat(stageReapOwnerPath(retainedReap)); statErr != nil {
		t.Fatalf("expected .owner retained while .lock unlink failed, stat err=%v", statErr)
	}

	// Call 2 retries unlinking .lock and then removes the wrapper + .owner.
	cleanup()
	if _, statErr := os.Stat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected .lock removed on retry cleanup, stat err=%v", statErr)
	}
	for _, gone := range []string{retainedReap, stageReapOwnerPath(retainedReap)} {
		if _, statErr := os.Stat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after retry cleanup, stat err=%v", gone, statErr)
		}
	}
}

func TestStageSnapshot_CleanupOnCleanupErrorReentrant(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink as root")
	}
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	tmpRoot := filepath.Join(base, "reentrant-tmp")
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", tmpRoot)
	t.Setenv("TMP", tmpRoot)
	t.Setenv("TEMP", tmpRoot)

	var (
		cleanupFn func()
		roSub     string
		reentered bool
	)
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		LiveDB: d,
		OnCleanupError: func(error) {
			if !reentered && roSub != "" {
				reentered = true
				_ = os.Chmod(roSub, 0o700)
				cleanupFn()
			}
		},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	cleanupFn = cleanup
	roSub = filepath.Join(staged, "ro-sub")
	if err := os.MkdirAll(roSub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(roSub, "payload.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roSub, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(roSub, 0o700) })

	// Must not deadlock when OnCleanupError calls cleanup() re-entrantly.
	cleanup()
	if !reentered {
		t.Fatal("expected OnCleanupError to re-enter cleanup()")
	}
	if _, statErr := os.Stat(staged); !os.IsNotExist(statErr) {
		t.Fatalf("expected re-entrant cleanup to remove %q, stat err=%v", staged, statErr)
	}
}

func TestStageSnapshot_CleanupRetriesQuarantinedStageWhenOriginalOccupied(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	var cleanupErrs []error
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := filepath.Dir(staged)
	lockPath := stageOwnerLockPath(stageRootDir)

	// Simulate final rmdir failing AND an unrelated replacement dir occupying
	// stageRootDir before move-back executes.
	origRemove := removeStageDirAtFunc
	rmdirErr := errors.New("transient final rmdir error")
	replacementKeep := filepath.Join(stageRootDir, "replacement-keep.txt")
	failFinal := true
	removeStageDirAtFunc = func(parentFD int, base string) error {
		if failFinal {
			failFinal = false
			if mkErr := os.MkdirAll(stageRootDir, 0o700); mkErr != nil {
				return mkErr
			}
			if wErr := os.WriteFile(replacementKeep, []byte("stay"), 0o600); wErr != nil {
				return wErr
			}
			return rmdirErr
		}
		return origRemove(parentFD, base)
	}
	t.Cleanup(func() { removeStageDirAtFunc = origRemove })

	cleanup()
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], rmdirErr) {
		t.Fatalf("expected 1 rmdirErr, got %v", cleanupErrs)
	}
	// Retry cleanup: must reclaim the retained quarantine dir + wrapper + .lock
	// while leaving the replacement dir at stageRootDir completely untouched!
	cleanup()
	if got, readErr := os.ReadFile(replacementKeep); readErr != nil || string(got) != "stay" {
		t.Fatalf("replacement dir disturbed during quarantine retry: got=(%q, %v)", got, readErr)
	}
	if _, statErr := os.Stat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected owner .lock removed after quarantine retry, stat err=%v", statErr)
	}
	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".treedb-reap-") {
			t.Fatalf("expected quarantine wrapper %q removed after retry", entry.Name())
		}
	}

	// Unmarked empty .treedb-reap-* wrapper MUST be preserved by sweeper.
	unmarkedReap := filepath.Join(stagingRoot, ".treedb-reap-unmarked-empty")
	if err := os.MkdirAll(unmarkedReap, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
	}
	if _, statErr := os.Stat(unmarkedReap); statErr != nil {
		t.Fatalf("expected unmarked empty quarantine dir %q preserved, stat err=%v", unmarkedReap, statErr)
	}

	// Simulate SIGKILL after recording .owner and unlinking .treedb-stage-nonce
	// inside a quarantined empty stage dir while a replacement occupies the
	// original stage path: sweeper must reclaim stage + wrapper + .owner + .lock
	// while leaving the replacement untouched.
	killedBase := "treedb-snap-killed-in-reap"
	killedOrigPath := filepath.Join(stagingRoot, killedBase)
	killedReapDir := filepath.Join(stagingRoot, ".treedb-reap-killed-0")
	killedStageDir := filepath.Join(killedReapDir, "stage")
	if err := os.MkdirAll(killedStageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(killedReapDir)
	if err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(killedStageDir)
	if err != nil {
		t.Fatal(err)
	}
	reapSys := reapInfo.Sys().(*syscall.Stat_t)
	stageSys := stageInfo.Sys().(*syscall.Stat_t)
	const killedNonce = "abcdef0123456789abcdef0123456789"
	killedMarker, ok := formatStageOwnerMarker(stageInfo, killedNonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(stageOwnerLockPath(killedOrigPath), []byte(killedMarker), 0o600); err != nil {
		t.Fatal(err)
	}
	rec := stageReapOwnerRecord{
		reapDev:   uint64(reapSys.Dev),
		reapIno:   uint64(reapSys.Ino),
		stageDev:  uint64(stageSys.Dev),
		stageIno:  uint64(stageSys.Ino),
		stageBase: killedBase,
		nonce:     killedNonce,
	}
	if err := os.WriteFile(stageReapOwnerPath(killedReapDir), []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		t.Fatal(err)
	}
	// Replacement dir now sits at killedOrigPath and must stay untouched.
	if err := os.MkdirAll(killedOrigPath, 0o700); err != nil {
		t.Fatal(err)
	}
	killedReplKeep := filepath.Join(killedOrigPath, "repl.txt")
	if err := os.WriteFile(killedReplKeep, []byte("keep-repl"), 0o600); err != nil {
		t.Fatal(err)
	}

	swept, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil || swept != 1 {
		t.Fatalf("expected sweeper to reclaim killed quarantined stage (1, nil), got (%d, %v)", swept, err)
	}
	for _, gone := range []string{killedReapDir, stageReapOwnerPath(killedReapDir), stageOwnerLockPath(killedOrigPath)} {
		if _, statErr := os.Stat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after quarantine sweep, stat err=%v", gone, statErr)
		}
	}
	if got, readErr := os.ReadFile(killedReplKeep); readErr != nil || string(got) != "keep-repl" {
		t.Fatalf("replacement dir at original path disturbed: got=(%q, %v)", got, readErr)
	}
	if _, statErr := os.Stat(unmarkedReap); statErr != nil {
		t.Fatalf("expected unmarked empty quarantine dir still preserved, stat err=%v", statErr)
	}
}

func TestSweepStaleSnapshotStageDirs_SkipsEmptyReapWhenRootLockHeld(t *testing.T) {
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	emptyReap := filepath.Join(stagingRoot, ".treedb-reap-active")
	if err := os.MkdirAll(emptyReap, 0o700); err != nil {
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(emptyReap)
	if err != nil {
		t.Fatal(err)
	}
	reapSys := reapInfo.Sys().(*syscall.Stat_t)
	rec := stageReapOwnerRecord{
		reapDev:   uint64(reapSys.Dev),
		reapIno:   uint64(reapSys.Ino),
		stageDev:  1,
		stageIno:  2,
		stageBase: "treedb-snap-active-reap",
		nonce:     "0123456789abcdef0123456789abcdef",
	}
	if err := os.WriteFile(stageReapOwnerPath(emptyReap), []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		t.Fatal(err)
	}
	// Hold shared root lock (as StageSnapshotDir cleanup() does) so sweeper skips.
	releaseSh, acquired, err := acquireStagingRootLock(context.Background(), stagingRoot, false)
	if err != nil || !acquired {
		t.Fatalf("acquireStagingRootLock(shared): acquired=%t err=%v", acquired, err)
	}
	if removed, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil || removed != 0 {
		releaseSh()
		t.Fatalf("expected sweep skip while shared root lock held, got (%d, %v)", removed, err)
	}
	if _, statErr := os.Stat(emptyReap); statErr != nil {
		releaseSh()
		t.Fatalf("expected %q preserved while shared root lock held, stat err=%v", emptyReap, statErr)
	}
	releaseSh()
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs after shared unlock: %v", err)
	}
	if _, statErr := os.Stat(emptyReap); !os.IsNotExist(statErr) {
		t.Fatalf("expected %q removed after shared unlock, stat err=%v", emptyReap, statErr)
	}
	if _, statErr := os.Stat(stageReapOwnerPath(emptyReap)); !os.IsNotExist(statErr) {
		t.Fatalf("expected owner file removed after shared unlock, stat err=%v", statErr)
	}
}

func TestStageSnapshot_ValidityMarkerRejectsFIFOAndDanglingSymlink(t *testing.T) {
	// (a) FIFO at .objstore_valid.json must not block and must fail closed.
	fifoDir := t.TempDir()
	markerFIFO := filepath.Join(fifoDir, validityMarkerFileName)
	if err := unix.Mkfifo(markerFIFO, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- checkLocalMaterializedSnapshot(fifoDir)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error reading FIFO validity marker, got nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("checkLocalMaterializedSnapshot blocked on FIFO validity marker")
	}

	// (b) Dangling symlink at .objstore_valid.json must fail closed (not treated as absent).
	symDir := t.TempDir()
	if err := os.Symlink(filepath.Join(symDir, "missing-target"), filepath.Join(symDir, validityMarkerFileName)); err != nil {
		t.Fatal(err)
	}
	if err := checkLocalMaterializedSnapshot(symDir); err == nil {
		t.Fatal("expected error reading dangling symlink validity marker, got nil")
	}

	// (c) Valid local marker with empty/null remote arrays passes; remote-backed
	// (including case-insensitive field names), wrong-type, deep-nested,
	// malformed/trailing-garbage, and oversized markers fail closed.
	validDir := t.TempDir()
	writeMarker := func(body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(validDir, validityMarkerFileName), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeMarker(`{"snapshot_id":"s1","hybrid":false,"remote_segments":[],"remote_column_assets":null}`)
	if err := checkLocalMaterializedSnapshot(validDir); err != nil {
		t.Fatalf("expected clean local validity marker to pass, got %v", err)
	}
	// Mixed-case field names matching encoding/json.Unmarshal semantics, plus
	// explicit remote_backed and legacy read-only remote digest markers.
	for _, remoteCase := range []string{
		`{"Hybrid":true}`,
		`{"Remote_Backed":true}`,
		`{"Remote_Segments":[{"id":"seg-1"}]}`,
		`{"Remote_Column_Assets":[{"id":"col-1"}]}`,
		`{"snapshot_id":"s1","meta_sha256":"abc","manifest_sha256":"def"}`,
		`{"snapshot_id":"s1","remote_backed":false,"hybrid":true}`,
		`{"snapshot_id":"s1","remote_backed":false,"remote_segments":[{"id":"seg-1"}]}`,
	} {
		writeMarker(remoteCase)
		if err := checkLocalMaterializedSnapshot(validDir); err == nil {
			t.Fatalf("expected remote-backed marker %s to fail closed", remoteCase)
		}
	}
	// Wrong JSON types for remote_backed / hybrid / meta_sha256 / manifest_sha256 / remote arrays.
	for _, badTypeCase := range []string{
		`{"remote_backed":"yes"}`,
		`{"remote_backed":123}`,
		`{"remote_backed":{}}`,
		`{"hybrid":"yes"}`,
		`{"meta_sha256":123}`,
		`{"manifest_sha256":true}`,
		`{"remote_segments":{}}`,
		`{"remote_segments":"x"}`,
		`{"remote_segments":123}`,
		`{"remote_segments":true}`,
		`{"remote_column_assets":{}}`,
		`{"remote_column_assets":"x"}`,
		`{"remote_column_assets":123}`,
		`{"remote_column_assets":false}`,
	} {
		writeMarker(badTypeCase)
		if err := checkLocalMaterializedSnapshot(validDir); err == nil {
			t.Fatalf("expected malformed field type marker %s to fail closed", badTypeCase)
		}
	}
	// Deeply nested JSON (well under maxValidityMarkerBytes) must fail depth guard.
	deepNest := `{"unknown":` + strings.Repeat("[", maxValidityMarkerJSONDepth+1) + strings.Repeat("]", maxValidityMarkerJSONDepth+1) + `}`
	writeMarker(deepNest)
	if err := checkLocalMaterializedSnapshot(validDir); err == nil || !strings.Contains(err.Error(), "nesting depth") {
		t.Fatalf("expected nesting depth error, got %v", err)
	}
	writeMarker(`{"snapshot_id":"s1"}{"extra":true}`)
	if err := checkLocalMaterializedSnapshot(validDir); err == nil {
		t.Fatal("expected trailing JSON garbage in validity marker to fail closed")
	}
	origCap := maxValidityMarkerBytes
	maxValidityMarkerBytes = 32
	t.Cleanup(func() { maxValidityMarkerBytes = origCap })
	writeMarker(`{"snapshot_id":"` + strings.Repeat("x", 64) + `"}`)
	if err := checkLocalMaterializedSnapshot(validDir); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected oversized validity marker error, got %v", err)
	}
}

func TestStageSnapshot_CleanupOnErrorHonorsCanceledContext(t *testing.T) {
	t.Run("contended_returns_promptly_for_sweep", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var (
			releaseEx   func()
			cleanupErrs []error
		)
		verifyErr := errors.New("verify failed")
		done := make(chan error, 1)
		go func() {
			_, _, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
				StagingRoot: stagingRoot,
				LiveDB:      d,
				VerifySnapshot: func(context.Context, string) error {
					rel, acq, rErr := acquireStagingRootLock(context.Background(), stagingRoot, true)
					if rErr != nil || !acq {
						t.Errorf("acquireStagingRootLock(exclusive): acq=%t err=%v", acq, rErr)
					} else {
						releaseEx = rel
					}
					cancel()
					return verifyErr
				},
				OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
			})
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, verifyErr) {
				if releaseEx != nil {
					releaseEx()
				}
				t.Fatalf("expected verifyErr, got %v", err)
			}
		case <-time.After(2 * time.Second):
			if releaseEx != nil {
				releaseEx()
			}
			t.Fatal("StageSnapshotDir cleanupOnError blocked despite canceled context")
		}
		if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], context.Canceled) {
			if releaseEx != nil {
				releaseEx()
			}
			t.Fatalf("expected context.Canceled reported to OnCleanupError, got %v", cleanupErrs)
		}
		if releaseEx != nil {
			releaseEx()
		}
		removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
		if sweepErr != nil || removed != 1 {
			t.Fatalf("expected sweeper to reclaim canceled-cleanup stage (1, nil), got (%d, %v)", removed, sweepErr)
		}
	})

	t.Run("uncontended_cleans_up_immediately", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var cleanupErrs []error
		verifyErr := errors.New("verify failed")
		_, _, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
			VerifySnapshot: func(context.Context, string) error {
				cancel()
				return verifyErr
			},
			OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
		})
		if !errors.Is(err, verifyErr) {
			t.Fatalf("expected verifyErr, got %v", err)
		}
		if len(cleanupErrs) != 0 {
			t.Fatalf("expected uncontended canceled cleanup to succeed without error, got %v", cleanupErrs)
		}
		entries, readErr := os.ReadDir(stagingRoot)
		if readErr != nil {
			t.Fatal(readErr)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
				t.Fatalf("expected stage %q removed immediately on uncontended canceled cleanup", entry.Name())
			}
		}
		removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
		if sweepErr != nil || removed != 0 {
			t.Fatalf("expected nothing left for sweeper (0, nil), got (%d, %v)", removed, sweepErr)
		}
	})
}

func TestSweepStaleSnapshotStageDirs_CrashAfterOwnerBeforeRenameAndOversizedOwner(t *testing.T) {
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// (a) Simulate crash after writing .owner BEFORE Renameat: empty wrapper + .owner
	// are removed, while the original stage and its .lock remain intact.
	origBase := "treedb-snap-prerename"
	origStage := filepath.Join(stagingRoot, origBase)
	if err := os.MkdirAll(origStage, 0o700); err != nil {
		t.Fatal(err)
	}
	nonce, _, unlock, err := acquireStageDirLock(origStage)
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	reapBase := ".treedb-reap-prerename-0"
	reapDir := filepath.Join(stagingRoot, reapBase)
	if err := os.MkdirAll(reapDir, 0o700); err != nil {
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(reapDir)
	if err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(origStage)
	if err != nil {
		t.Fatal(err)
	}
	reapSys := reapInfo.Sys().(*syscall.Stat_t)
	stageSys := stageInfo.Sys().(*syscall.Stat_t)
	rec := stageReapOwnerRecord{
		reapDev:   uint64(reapSys.Dev),
		reapIno:   uint64(reapSys.Ino),
		stageDev:  uint64(stageSys.Dev),
		stageIno:  uint64(stageSys.Ino),
		stageBase: origBase,
		nonce:     nonce,
	}
	if err := os.WriteFile(stageReapOwnerPath(reapDir), []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		t.Fatal(err)
	}
	if swept, err := sweepQuarantineDirUnix(stagingRoot, reapBase); err != nil || swept {
		t.Fatalf("sweepQuarantineDirUnix = (%t, %v), want (false, nil)", swept, err)
	}
	for _, gone := range []string{reapDir, stageReapOwnerPath(reapDir)} {
		if _, statErr := os.Stat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed, stat err=%v", gone, statErr)
		}
	}
	for _, kept := range []string{origStage, stageOwnerLockPath(origStage)} {
		if _, statErr := os.Stat(kept); statErr != nil {
			t.Fatalf("expected original %q preserved after pre-rename crash recovery, stat err=%v", kept, statErr)
		}
	}

	// (b) Oversized .owner file (> maxStageOwnerRecordBytes) is rejected without unbounded read.
	bigReap := filepath.Join(stagingRoot, ".treedb-reap-oversized-0")
	if err := os.MkdirAll(bigReap, 0o700); err != nil {
		t.Fatal(err)
	}
	bigOwner := stageReapOwnerPath(bigReap)
	if err := os.WriteFile(bigOwner, []byte(strings.Repeat("a", maxStageOwnerRecordBytes+128)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readOptionalRegularFile(bigOwner, maxStageOwnerRecordBytes); err == nil || !strings.Contains(err.Error(), "exceeds maximum size") {
		t.Fatalf("expected oversized .owner error, got %v", err)
	}
	if swept, err := sweepQuarantineDirUnix(stagingRoot, filepath.Base(bigReap)); err != nil || swept {
		t.Fatalf("expected oversized .owner wrapper skipped (false, nil), got (%t, %v)", swept, err)
	}
	if _, statErr := os.Stat(bigReap); statErr != nil {
		t.Fatalf("expected wrapper with oversized .owner preserved, stat err=%v", statErr)
	}
}

func TestOpenSourceRegularNoFollow_RejectsFIFOAndSymlink(t *testing.T) {
	srcRoot := t.TempDir()
	dstRoot := t.TempDir()

	// (a) FIFO at source file must fail promptly without blocking.
	fifoRel := "value_vlog/fifo.log"
	if err := os.MkdirAll(filepath.Join(srcRoot, "value_vlog"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(srcRoot, filepath.FromSlash(fifoRel)), 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := digestFile(context.Background(), srcRoot, fifoRel, make([]byte, 128))
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected digestFile on FIFO to fail")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("digestFile blocked on FIFO")
	}

	// (b) Symlink leaf and symlink intermediate directory must fail closed.
	outsideFile := filepath.Join(t.TempDir(), "outside.bin")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	symLeafRel := "leaf.bin"
	if err := os.Symlink(outsideFile, filepath.Join(srcRoot, symLeafRel)); err != nil {
		t.Fatal(err)
	}
	dstRootHandle, err := os.OpenRoot(dstRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer dstRootHandle.Close()
	if _, err := copyFileWithDigestInRoot(context.Background(), srcRoot, symLeafRel, dstRootHandle, make([]byte, 128), nil); !errors.Is(err, errSnapshotSymlink) {
		t.Fatalf("expected errSnapshotSymlink for symlink leaf, got %v", err)
	}
	outsideDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(outsideDir, "seg.log"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(srcRoot, "leaf_vlog")); err != nil {
		t.Fatal(err)
	}
	if _, err := stageImmutableFileInRoot(context.Background(), srcRoot, "leaf_vlog/seg.log", dstRootHandle, make([]byte, 128), nil); err == nil {
		t.Fatal("expected stageImmutableFileInRoot through symlink directory to fail")
	}
}

func TestStageSnapshot_CleanupPreservesReplacedOwnerLock(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	lockPath := stageOwnerLockPath(filepath.Dir(staged))
	// Atomically replace <stageRoot>.lock with a distinct regular file.
	tmpRepl := lockPath + ".repl"
	const replBody = "replacement-owner-lock\n"
	if err := os.WriteFile(tmpRepl, []byte(replBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpRepl, lockPath); err != nil {
		t.Fatal(err)
	}
	cleanup()
	got, readErr := os.ReadFile(lockPath)
	if readErr != nil || string(got) != replBody {
		t.Fatalf("expected replaced owner lock preserved: got=(%q, %v), want %q", got, readErr, replBody)
	}
}

func TestSweepStaleSnapshotStageDirs_PreservesReapWrapperWhileOwnerLockBusyOrUnremovable(t *testing.T) {
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	origBase := "treedb-snap-empty-reap-lock"
	origStage := filepath.Join(stagingRoot, origBase)
	if err := os.MkdirAll(origStage, 0o700); err != nil {
		t.Fatal(err)
	}
	nonce, _, unlock, err := acquireStageDirLock(origStage)
	if err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(origStage)
	if err != nil {
		unlock()
		t.Fatal(err)
	}
	stageSys := stageInfo.Sys().(*syscall.Stat_t)
	if err := os.RemoveAll(origStage); err != nil {
		unlock()
		t.Fatal(err)
	}
	reapBase := ".treedb-reap-lockorder-0"
	reapDir := filepath.Join(stagingRoot, reapBase)
	if err := os.MkdirAll(reapDir, 0o700); err != nil {
		unlock()
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(reapDir)
	if err != nil {
		unlock()
		t.Fatal(err)
	}
	reapSys := reapInfo.Sys().(*syscall.Stat_t)
	rec := stageReapOwnerRecord{
		reapDev:   uint64(reapSys.Dev),
		reapIno:   uint64(reapSys.Ino),
		stageDev:  uint64(stageSys.Dev),
		stageIno:  uint64(stageSys.Ino),
		stageBase: origBase,
		nonce:     nonce,
	}
	ownerPath := stageReapOwnerPath(reapDir)
	if err := os.WriteFile(ownerPath, []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		unlock()
		t.Fatal(err)
	}
	lockPath := stageOwnerLockPath(origStage)

	// (a) While <base>.lock is still held (busy), sweeper must preserve both
	// <reapDir> and <reapDir>.owner.
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
		unlock()
		t.Fatalf("SweepStaleSnapshotStageDirs (busy lock): %v", err)
	}
	for _, kept := range []string{lockPath, reapDir, ownerPath} {
		if _, statErr := os.Stat(kept); statErr != nil {
			unlock()
			t.Fatalf("expected %q preserved while owner lock is busy, stat err=%v", kept, statErr)
		}
	}
	unlock()

	// (b) When unlinking <base>.lock fails transiently, sweeper must still
	// preserve <reapDir> and <reapDir>.owner for the next sweep.
	origRmLock := removeStageOwnerLockInRootFunc
	unlinkErr := errors.New("lock unlink busy")
	wantLockBase := filepath.Base(lockPath)
	failOnce := true
	removeStageOwnerLockInRootFunc = func(stagingRoot *os.Root, p string, lockBase string, info os.FileInfo) error {
		if failOnce && lockBase == wantLockBase {
			failOnce = false
			return unlinkErr
		}
		return origRmLock(stagingRoot, p, lockBase, info)
	}
	t.Cleanup(func() { removeStageOwnerLockInRootFunc = origRmLock })
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); !errors.Is(err, unlinkErr) {
		t.Fatalf("expected unlinkErr from sweep, got %v", err)
	}
	for _, kept := range []string{lockPath, reapDir, ownerPath} {
		if _, statErr := os.Stat(kept); statErr != nil {
			t.Fatalf("expected %q preserved after failed lock unlink, stat err=%v", kept, statErr)
		}
	}

	// (c) Next sweep removes <base>.lock first, then <reapDir> and <reapDir>.owner.
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs (retry): %v", err)
	}
	for _, gone := range []string{lockPath, reapDir, ownerPath} {
		if _, statErr := os.Stat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after retry sweep, stat err=%v", gone, statErr)
		}
	}
}

func TestRestoreStageDirNonceFD_IncompleteWriteRemovesPartialFile(t *testing.T) {
	dir := t.TempDir()
	dirFD, err := openDirNoFollow(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(dirFD)

	origWriter := writeStageDirNonceFile
	writeErr := errors.New("short nonce write")
	writeStageDirNonceFile = func(f *os.File, body string) error {
		_, _ = f.WriteString(body[:4])
		return writeErr
	}
	t.Cleanup(func() { writeStageDirNonceFile = origWriter })

	if err := restoreStageDirNonceFD(dirFD, "0123456789abcdef0123456789abcdef"); !errors.Is(err, writeErr) {
		t.Fatalf("expected writeErr, got %v", err)
	}
	if _, statErr := os.Lstat(filepath.Join(dir, stageNonceFileName)); !os.IsNotExist(statErr) {
		t.Fatalf("expected partial nonce file removed after incomplete write, stat err=%v", statErr)
	}
}

func TestStageSnapshot_CleanupRetryPreservesReplacedQuarantineWrapper(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(error) {},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	lockPath := stageOwnerLockPath(filepath.Dir(staged))

	origRmLock := removeStageOwnerLockFunc
	lockFailErr := errors.New("lock unlink transient")
	failOnce := true
	removeStageOwnerLockFunc = func(p string, info os.FileInfo) error {
		if failOnce && p == lockPath {
			failOnce = false
			return lockFailErr
		}
		return origRmLock(p, info)
	}
	t.Cleanup(func() { removeStageOwnerLockFunc = origRmLock })

	// Call 1 removes stage dir, fails to unlink .lock, retains reap wrapper + .owner.
	cleanup()
	var reapDir string
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), stageReapDirPrefix) && !strings.HasSuffix(entry.Name(), stageReapOwnerSuffix) {
			reapDir = filepath.Join(stagingRoot, entry.Name())
		}
	}
	if reapDir == "" {
		t.Fatal("expected quarantine wrapper retained after lock unlink failure")
	}

	// Replace the retained quarantine wrapper with an unrelated empty dir.
	origWrapperMoved := reapDir + ".moved"
	if err := os.Rename(reapDir, origWrapperMoved); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(origWrapperMoved) })
	if err := os.Mkdir(reapDir, 0o700); err != nil {
		t.Fatal(err)
	}
	replInfo, err := os.Lstat(reapDir)
	if err != nil {
		t.Fatal(err)
	}

	// Call 2 MUST preserve the replacement wrapper, its .owner file, and the owner lock.
	cleanup()
	afterInfo, statErr := os.Lstat(reapDir)
	if statErr != nil || !os.SameFile(replInfo, afterInfo) {
		t.Fatalf("expected replacement quarantine wrapper preserved, statErr=%v same=%t", statErr, statErr == nil && os.SameFile(replInfo, afterInfo))
	}
	if _, statErr := os.Stat(stageReapOwnerPath(reapDir)); statErr != nil {
		t.Fatalf("expected .owner preserved when wrapper changed, statErr=%v", statErr)
	}
	if _, statErr := os.Stat(lockPath); statErr != nil {
		t.Fatalf("expected owner lock preserved when wrapper changed, statErr=%v", statErr)
	}
}

func TestStageSnapshot_CleanupRetryUnlinksOwnerLockWhenQuarantineWrapperRemoved(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(error) {},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	lockPath := stageOwnerLockPath(filepath.Dir(staged))

	origRmLock := removeStageOwnerLockFunc
	failOnce := true
	removeStageOwnerLockFunc = func(p string, info os.FileInfo) error {
		if failOnce && p == lockPath {
			failOnce = false
			return errors.New("lock unlink transient")
		}
		return origRmLock(p, info)
	}
	t.Cleanup(func() { removeStageOwnerLockFunc = origRmLock })

	// Call 1 removes stage dir, fails to unlink .lock, retains reap wrapper + .owner.
	cleanup()
	var reapDir string
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), stageReapDirPrefix) && !strings.HasSuffix(entry.Name(), stageReapOwnerSuffix) {
			reapDir = filepath.Join(stagingRoot, entry.Name())
		}
	}
	if reapDir == "" {
		t.Fatal("expected quarantine wrapper retained after lock unlink failure")
	}

	// Simulate a sweeper having already removed the empty wrapper + .owner.
	if err := os.Remove(reapDir); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(stageReapOwnerPath(reapDir))

	// Call 2 MUST proceed to unlink and release the owner lock.
	cleanup()
	if _, statErr := os.Stat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected owner lock removed when quarantine wrapper already absent, statErr=%v", statErr)
	}
}

func TestStageSnapshot_FailedLocklessStagingReturnsRetryableCleanup(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	tmpRoot := filepath.Join(base, "lockless-tmp")
	if err := os.MkdirAll(tmpRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TMPDIR", tmpRoot)
	t.Setenv("TMP", tmpRoot)
	t.Setenv("TEMP", tmpRoot)

	origRemove := removeStageDirAtFunc
	transientErr := errors.New("transient lockless rmdir failure")
	failOnce := true
	removeStageDirAtFunc = func(parentFD int, base string) error {
		if failOnce {
			failOnce = false
			return transientErr
		}
		return origRemove(parentFD, base)
	}
	t.Cleanup(func() { removeStageDirAtFunc = origRemove })

	var cleanupErrs []error
	verifyErr := errors.New("verify boom")
	dir, retryCleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		LiveDB:         d,
		VerifySnapshot: func(context.Context, string) error { return verifyErr },
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if dir != "" || !errors.Is(err, verifyErr) {
		if retryCleanup != nil {
			retryCleanup()
		}
		t.Fatalf("expected (\"\", retryCleanup, verifyErr), got (%q, %v)", dir, err)
	}
	if retryCleanup == nil {
		t.Fatal("expected non-nil retryable cleanup on failed lockless staging")
	}
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], transientErr) {
		retryCleanup()
		t.Fatalf("expected 1 transientErr, got %v", cleanupErrs)
	}
	// Calling retryCleanup removes the remaining quarantined stage directory.
	retryCleanup()
	entries, readErr := os.ReadDir(tmpRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) || strings.HasPrefix(entry.Name(), stageReapDirPrefix) {
			t.Fatalf("expected %q removed after retryable cleanup", entry.Name())
		}
	}
}

func TestStageSnapshot_ExplicitRootWorksWhenTMPDIRMissing(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "explicit-stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	missingTmp := filepath.Join(base, "does-not-exist-tmp")
	t.Setenv("TMPDIR", missingTmp)
	t.Setenv("TMP", missingTmp)
	t.Setenv("TEMP", missingTmp)

	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir with explicit root and missing TMPDIR: %v", err)
	}
	defer cleanup()
	wantStagingRoot := stagingRoot
	if resolved, rerr := filepath.EvalSymlinks(stagingRoot); rerr == nil {
		wantStagingRoot = resolved
	}
	if !strings.HasPrefix(staged, wantStagingRoot+string(filepath.Separator)) {
		t.Fatalf("expected staged path under %q, got %q", wantStagingRoot, staged)
	}
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs with explicit root and missing TMPDIR: %v", err)
	}
}

func TestStageSnapshot_VerifySnapshotPanicCleansUpAndReleasesLock(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	const panicVal = "verify panic boom"
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _, _ = StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
			VerifySnapshot: func(context.Context, string) error {
				panic(panicVal)
			},
		})
	}()
	if recovered != panicVal {
		t.Fatalf("expected panic %q propagated, got %v", panicVal, recovered)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) || strings.HasPrefix(entry.Name(), stageReapDirPrefix) {
			t.Fatalf("expected stage %q cleaned up after VerifySnapshot panic", entry.Name())
		}
	}
}

func TestStageSnapshot_OnCleanupErrorPanicReleasesOwnerLockForSweep(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	origRemove := removeStageDirAtFunc
	removeStageDirAtFunc = func(int, string) error { return errors.New("transient rmdir error") }
	t.Cleanup(func() { removeStageDirAtFunc = origRemove })

	const cleanupPanic = "on-cleanup-error panic"
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _, _ = StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot:    stagingRoot,
			LiveDB:         d,
			VerifySnapshot: func(context.Context, string) error { return errors.New("verify failed") },
			OnCleanupError: func(error) { panic(cleanupPanic) },
		})
	}()
	if recovered != cleanupPanic {
		t.Fatalf("expected panic %q propagated, got %v", cleanupPanic, recovered)
	}
	// Restore rmdir and prove the owner lock FD was released despite the panic.
	removeStageDirAtFunc = origRemove
	removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
	if sweepErr != nil || removed != 1 {
		t.Fatalf("expected sweeper to reclaim stage after OnCleanupError panic (1, nil), got (%d, %v)", removed, sweepErr)
	}
}

func TestStageSnapshot_RetryQuarantinedStageWithMissingNonceViaOwnerRecord(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	var cleanupErrs []error
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	lockPath := stageOwnerLockPath(filepath.Dir(staged))

	origRemove := removeStageDirAtFunc
	origWriter := writeStageDirNonceFile
	rmdirErr := errors.New("final rmdir transient")
	restoreErr := errors.New("nonce restore transient")
	failOnce := true
	removeStageDirAtFunc = func(parentFD int, base string) error {
		if failOnce {
			failOnce = false
			return rmdirErr
		}
		return origRemove(parentFD, base)
	}
	writeStageDirNonceFile = func(*os.File, string) error { return restoreErr }
	t.Cleanup(func() {
		removeStageDirAtFunc = origRemove
		writeStageDirNonceFile = origWriter
	})

	// Call 1: final rmdir fails AND nonce restore fails; both errors are joined
	// and reported, leaving the quarantined stage without .treedb-stage-nonce
	// but with its validated sibling .owner record intact.
	cleanup()
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], rmdirErr) || !errors.Is(cleanupErrs[0], restoreErr) {
		t.Fatalf("expected joined (rmdirErr, restoreErr), got %v", cleanupErrs)
	}

	// Call 2: in-process retry MUST validate .owner and finish removing the
	// quarantined stage, wrapper, .owner, and .lock.
	cleanup()
	if _, statErr := os.Stat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected owner lock removed after retry via .owner, statErr=%v", statErr)
	}
	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) || strings.HasPrefix(entry.Name(), stageReapDirPrefix) {
			t.Fatalf("expected %q removed after retry via .owner", entry.Name())
		}
	}
}

func TestStageSnapshot_CanceledContextSkipsCheckpoint(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	if err := os.MkdirAll(filepath.Join(dbDir, "value_vlog"), 0o700); err != nil {
		t.Fatal(err)
	}
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// (a) Pre-canceled context never invokes Checkpoint.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if _, _, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB: checkpointHookDB{
			dir: dbDir,
			checkpoint: func() error {
				called = true
				return nil
			},
		},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if called {
		t.Fatal("expected Checkpoint not to be called on canceled context")
	}

	// (b) Canceling ctx inside identity walk stops validation promptly.
	ctx2, cancel2 := context.WithCancel(context.Background())
	origSame := sameFileFunc
	sameFileFunc = func(a, b os.FileInfo) bool {
		cancel2()
		return origSame(a, b)
	}
	t.Cleanup(func() { sameFileFunc = origSame })
	if _, err := isSameOrWithinDirCtx(ctx2, dbDir, stagingRoot); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected isSameOrWithinDirCtx to abort with context.Canceled, got %v", err)
	}
}

func TestStageSnapshot_InitialLstatFailureCleansUpAllocatedStage(t *testing.T) {
	runCase := func(t *testing.T, mode string) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}

		origLstat := stageDirLstatFunc
		injectedErr := errors.New("injected initial lstat error")
		var replacedPath string
		wantStagingRoot := stagingRoot
		if resolved, rerr := filepath.EvalSymlinks(stagingRoot); rerr == nil {
			wantStagingRoot = resolved
		}
		var renamedAside string
		stageDirLstatFunc = func(path string) (os.FileInfo, error) {
			switch mode {
			case "wrapper_lstat_error":
				if filepath.Dir(path) == wantStagingRoot && strings.HasPrefix(filepath.Base(path), snapshotStageDirPrefix) {
					return nil, injectedErr
				}
			case "wrapper_already_absent":
				if filepath.Dir(path) == wantStagingRoot && strings.HasPrefix(filepath.Base(path), snapshotStageDirPrefix) {
					_ = os.RemoveAll(path)
					return nil, os.ErrNotExist
				}
			case "wrapper_replaced_preserved":
				if filepath.Dir(path) == wantStagingRoot && strings.HasPrefix(filepath.Base(path), snapshotStageDirPrefix) {
					replacedPath = path
					renamedAside = path + ".aside"
					if err := os.Rename(path, renamedAside); err != nil {
						return nil, err
					}
					if err := os.Mkdir(path, 0o700); err != nil {
						return nil, err
					}
					if err := os.WriteFile(filepath.Join(path, "sentinel.txt"), []byte("keep-me"), 0o600); err != nil {
						return nil, err
					}
					return nil, injectedErr
				}
			case "data_lstat_error":
				if filepath.Base(path) == "data" && filepath.Dir(filepath.Dir(path)) == wantStagingRoot {
					return nil, injectedErr
				}
			}
			return origLstat(path)
		}
		t.Cleanup(func() {
			stageDirLstatFunc = origLstat
			if renamedAside != "" {
				_ = os.RemoveAll(renamedAside)
			}
		})

		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
		})
		if err == nil {
			if cleanup != nil {
				cleanup()
			}
			t.Fatalf("expected StageSnapshotDir to fail in mode %q, got staged=%q", mode, staged)
		}
		if mode == "wrapper_replaced_preserved" {
			got, readErr := os.ReadFile(filepath.Join(replacedPath, "sentinel.txt"))
			if readErr != nil || string(got) != "keep-me" {
				t.Fatalf("replacement directory was damaged during rollback: got=%q err=%v", got, readErr)
			}
			return
		}
		entries, readErr := os.ReadDir(stagingRoot)
		if readErr != nil {
			t.Fatal(readErr)
		}
		for _, entry := range entries {
			name := entry.Name()
			if strings.HasPrefix(name, snapshotStageDirPrefix) || strings.HasPrefix(name, stageReapDirPrefix) {
				t.Fatalf("mode %q leaked staging artifact %q", mode, name)
			}
		}
	}

	for _, mode := range []string{
		"wrapper_lstat_error",
		"wrapper_already_absent",
		"wrapper_replaced_preserved",
		"data_lstat_error",
	} {
		t.Run(mode, func(t *testing.T) { runCase(t, mode) })
	}
}

func TestStageSnapshot_CleanupRemovesOwnerLockWhenReturnedWrapperAlreadyGone(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	var cleanupErrs []error
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := filepath.Dir(staged)
	lockPath := stageOwnerLockPath(stageRootDir)

	// Externally remove the stage wrapper while leaving the sibling owner lock.
	if err := os.RemoveAll(stageRootDir); err != nil {
		t.Fatalf("RemoveAll(stageRootDir): %v", err)
	}
	if _, statErr := os.Stat(lockPath); statErr != nil {
		t.Fatalf("expected sibling owner lock still present before cleanup, statErr=%v", statErr)
	}

	// First cleanup fails to unlink the owner lock: must report error and stay retryable.
	origRmLock := removeStageOwnerLockFunc
	transientErr := errors.New("injected lock unlink error on absent wrapper")
	failOnce := true
	removeStageOwnerLockFunc = func(p string, info os.FileInfo) error {
		if failOnce && p == lockPath {
			failOnce = false
			return transientErr
		}
		return origRmLock(p, info)
	}
	t.Cleanup(func() { removeStageOwnerLockFunc = origRmLock })

	cleanup()
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], transientErr) {
		t.Fatalf("expected 1 transientErr from first cleanup, got %v", cleanupErrs)
	}
	if _, statErr := os.Stat(lockPath); statErr != nil {
		t.Fatalf("expected owner lock still present after failed unlink, statErr=%v", statErr)
	}

	// Second cleanup retries owner lock removal and succeeds.
	cleanup()
	if _, statErr := os.Stat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected owner lock removed on retry after absent wrapper, statErr=%v", statErr)
	}
}

func TestStageSnapshot_OwnerLockFailureDoesNotRemoveReplacedDir(t *testing.T) {
	for _, tc := range []struct {
		name      string
		injectErr error
		wantOK    bool
	}{
		{name: "hard_lock_error", injectErr: errors.New("injected owner lock failure"), wantOK: false},
		{name: "lock_exists_retry", injectErr: os.ErrExist, wantOK: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			dbDir := filepath.Join(base, "db")
			d := openStagingTestDB(t, dbDir)
			defer func() { _ = d.Close() }()

			stagingRoot := filepath.Join(base, "stage-root")
			if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
				t.Fatal(err)
			}

			origAcquire := acquireStageDirLockInRootFunc
			var replacedPath string
			var renamedAside string
			injectedOnce := false
			acquireStageDirLockInRootFunc = func(stagingRootHandle *os.Root, stageBase string, candRoot *os.Root, dir string) (string, os.FileInfo, os.FileInfo, func(), error) {
				if !injectedOnce {
					injectedOnce = true
					replacedPath = dir
					renamedAside = dir + ".aside"
					if err := os.Rename(dir, renamedAside); err != nil {
						return "", nil, nil, nil, err
					}
					if err := os.Mkdir(dir, 0o700); err != nil {
						return "", nil, nil, nil, err
					}
					if err := os.WriteFile(filepath.Join(dir, "sentinel.txt"), []byte("keep-replacement"), 0o600); err != nil {
						return "", nil, nil, nil, err
					}
					return "", nil, nil, nil, tc.injectErr
				}
				return origAcquire(stagingRootHandle, stageBase, candRoot, dir)
			}
			t.Cleanup(func() {
				acquireStageDirLockInRootFunc = origAcquire
				if renamedAside != "" {
					_ = os.RemoveAll(renamedAside)
				}
			})

			staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
				StagingRoot: stagingRoot,
				LiveDB:      d,
			})
			if tc.wantOK {
				if err != nil {
					t.Fatalf("expected retry to succeed after os.ErrExist, got %v", err)
				}
				if cleanup != nil {
					cleanup()
				}
				if filepath.Dir(staged) == replacedPath {
					t.Fatalf("expected retry to allocate new stage dir, reused %q", replacedPath)
				}
			} else {
				if err == nil {
					if cleanup != nil {
						cleanup()
					}
					t.Fatal("expected StageSnapshotDir to fail on hard owner-lock error")
				}
			}
			got, readErr := os.ReadFile(filepath.Join(replacedPath, "sentinel.txt"))
			if readErr != nil || string(got) != "keep-replacement" {
				t.Fatalf("replacement directory was damaged on owner-lock rollback: got=%q err=%v", got, readErr)
			}
		})
	}
}

func TestStageSnapshot_BoundWritesRefuseSymlinkAndDetectReplacedStageDuringVerify(t *testing.T) {
	t.Run("symlink_destination_refused", func(t *testing.T) {
		base := t.TempDir()
		srcDir := filepath.Join(base, "src")
		dstDir := filepath.Join(base, "dst")
		outsideFile := filepath.Join(base, "outside.txt")
		if err := os.MkdirAll(filepath.Join(srcDir, "value_vlog"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dstDir, "value_vlog"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "index.db"), []byte("source-index"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "value_vlog", "000001.log"), []byte("source-log"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(outsideFile, []byte("do-not-overwrite"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideFile, filepath.Join(dstDir, "index.db")); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outsideFile, filepath.Join(dstDir, "value_vlog", "000001.log")); err != nil {
			t.Fatal(err)
		}

		dstRoot, err := os.OpenRoot(dstDir)
		if err != nil {
			t.Fatal(err)
		}
		defer dstRoot.Close()

		buf := make([]byte, 4096)
		if _, err := copyFileWithDigestInRoot(context.Background(), srcDir, "index.db", dstRoot, buf, nil); err == nil {
			t.Fatal("expected copyFileWithDigestInRoot to reject symlink destination")
		}
		if _, err := stageImmutableFileInRoot(context.Background(), srcDir, "value_vlog/000001.log", dstRoot, buf, nil); err == nil {
			t.Fatal("expected stageImmutableFileInRoot to reject symlink destination")
		}
		got, readErr := os.ReadFile(outsideFile)
		if readErr != nil || string(got) != "do-not-overwrite" {
			t.Fatalf("outside symlink target was modified: got=%q err=%v", got, readErr)
		}
	})

	t.Run("replaced_stage_before_verify_fails_handoff", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}

		origHook := beforeVerifyPrivateStageHook
		var replacedRoot string
		var renamedAside string
		swapped := false
		beforeVerifyPrivateStageHook = func(stageRootDir, stageDir string) {
			if swapped {
				return
			}
			swapped = true
			replacedRoot = stageRootDir
			renamedAside = stageRootDir + ".aside"
			if err := os.Rename(stageRootDir, renamedAside); err != nil {
				t.Errorf("rename stageRootDir aside: %v", err)
				return
			}
			if err := os.MkdirAll(filepath.Join(stageRootDir, "data"), 0o700); err != nil {
				t.Errorf("mkdir replacement: %v", err)
				return
			}
			if err := os.WriteFile(filepath.Join(stageRootDir, "data", "sentinel.txt"), []byte("do-not-touch"), 0o600); err != nil {
				t.Errorf("write sentinel: %v", err)
			}
		}
		t.Cleanup(func() {
			beforeVerifyPrivateStageHook = origHook
			if renamedAside != "" {
				_ = os.RemoveAll(renamedAside)
			}
		})

		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
		})
		if err == nil {
			if cleanup != nil {
				cleanup()
			}
			t.Fatalf("expected StageSnapshotDir to fail handoff after stage replacement, got staged=%q", staged)
		}
		if !errors.Is(err, errSnapshotStageDirChanged) {
			t.Fatalf("expected errSnapshotStageDirChanged, got %v", err)
		}
		got, readErr := os.ReadFile(filepath.Join(replacedRoot, "data", "sentinel.txt"))
		if readErr != nil || string(got) != "do-not-touch" {
			t.Fatalf("replacement directory was modified or deleted during verify/rollback: got=%q err=%v", got, readErr)
		}
	})
}

func TestAcquireStageDirLockInRoot_RefusesExistingNonceAndBoundRollback(t *testing.T) {
	t.Run("existing_nonce_refused_without_truncation", func(t *testing.T) {
		base := t.TempDir()
		stageBase := "treedb-snap-existing-nonce"
		stageDir := filepath.Join(base, stageBase)
		if err := os.MkdirAll(stageDir, 0o700); err != nil {
			t.Fatal(err)
		}
		noncePath := filepath.Join(stageDir, stageNonceFileName)
		const existingNonce = "pre-existing-nonce-sentinel\n"
		if err := os.WriteFile(noncePath, []byte(existingNonce), 0o600); err != nil {
			t.Fatal(err)
		}

		rootHandle, err := os.OpenRoot(base)
		if err != nil {
			t.Fatal(err)
		}
		defer rootHandle.Close()
		candRoot, err := rootHandle.OpenRoot(stageBase)
		if err != nil {
			t.Fatal(err)
		}
		defer candRoot.Close()

		_, _, _, unlock, err := acquireStageDirLockInRoot(rootHandle, stageBase, candRoot)
		if err == nil {
			unlock()
			t.Fatal("expected acquireStageDirLockInRoot to reject existing nonce file")
		}
		if !errors.Is(err, os.ErrExist) {
			t.Fatalf("expected os.ErrExist, got %v", err)
		}
		got, readErr := os.ReadFile(noncePath)
		if readErr != nil || string(got) != existingNonce {
			t.Fatalf("existing nonce file was modified: got=(%q, %v), want %q", got, readErr, existingNonce)
		}
		if _, statErr := os.Lstat(stageOwnerLockPath(stageDir)); !os.IsNotExist(statErr) {
			t.Fatalf("expected no sibling owner lock created when nonce already exists, statErr=%v", statErr)
		}
	})

	t.Run("replaced_stage_dir_nonce_and_rollback_stay_bound", func(t *testing.T) {
		base := t.TempDir()
		stageBase := "treedb-snap-bound-nonce"
		stageDir := filepath.Join(base, stageBase)
		if err := os.MkdirAll(stageDir, 0o700); err != nil {
			t.Fatal(err)
		}
		lockPath := stageOwnerLockPath(stageDir)
		const existingLock = "collision-owner-lock\n"
		if err := os.WriteFile(lockPath, []byte(existingLock), 0o600); err != nil {
			t.Fatal(err)
		}

		rootHandle, err := os.OpenRoot(base)
		if err != nil {
			t.Fatal(err)
		}
		defer rootHandle.Close()
		candRoot, err := rootHandle.OpenRoot(stageBase)
		if err != nil {
			t.Fatal(err)
		}
		defer candRoot.Close()

		// Swap stageDir pathname to a replacement directory containing its own
		// nonce file; candRoot remains bound to the original directory.
		origMoved := stageDir + ".orig"
		if err := os.Rename(stageDir, origMoved); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(stageDir, 0o700); err != nil {
			t.Fatal(err)
		}
		replacementNoncePath := filepath.Join(stageDir, stageNonceFileName)
		const replacementNonce = "replacement-dir-nonce\n"
		if err := os.WriteFile(replacementNoncePath, []byte(replacementNonce), 0o600); err != nil {
			t.Fatal(err)
		}

		_, _, _, unlock, err := acquireStageDirLockInRoot(rootHandle, stageBase, candRoot)
		if err == nil {
			unlock()
			t.Fatal("expected acquireStageDirLockInRoot to fail on colliding owner lock")
		}
		if !errors.Is(err, os.ErrExist) {
			t.Fatalf("expected os.ErrExist, got %v", err)
		}
		gotRepl, readErr := os.ReadFile(replacementNoncePath)
		if readErr != nil || string(gotRepl) != replacementNonce {
			t.Fatalf("replacement directory nonce was damaged: got=(%q, %v), want %q", gotRepl, readErr, replacementNonce)
		}
		if _, statErr := os.Lstat(filepath.Join(origMoved, stageNonceFileName)); !os.IsNotExist(statErr) {
			t.Fatalf("expected bound nonce rollback inside original dir, statErr=%v", statErr)
		}
		gotLock, lockReadErr := os.ReadFile(lockPath)
		if lockReadErr != nil || string(gotLock) != existingLock {
			t.Fatalf("existing owner lock was modified: got=(%q, %v), want %q", gotLock, lockReadErr, existingLock)
		}
	})
}

func TestStageSnapshot_AllocationAndLocksStayBoundWhenStagingRootSwapped(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	origMoved := stagingRoot + ".orig"

	origHook := afterValidateStagingRootHook
	swapped := false
	afterValidateStagingRootHook = func(validatedRoot string) {
		if swapped {
			return
		}
		swapped = true
		if err := os.Rename(validatedRoot, origMoved); err != nil {
			t.Errorf("rename validatedRoot: %v", err)
			return
		}
		if err := os.Mkdir(validatedRoot, 0o700); err != nil {
			t.Errorf("mkdir swapped stagingRoot: %v", err)
			return
		}
		if err := os.WriteFile(filepath.Join(validatedRoot, "sentinel.txt"), []byte("swapped-root-keep"), 0o600); err != nil {
			t.Errorf("write sentinel: %v", err)
		}
	}
	t.Cleanup(func() {
		afterValidateStagingRootHook = origHook
		_ = os.RemoveAll(origMoved)
	})

	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err == nil {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected StageSnapshotDir to fail when stagingRoot is swapped after validation, got staged=%q", staged)
	}
	if !errors.Is(err, errSnapshotStageDirChanged) {
		t.Fatalf("expected errSnapshotStageDirChanged, got %v", err)
	}

	// Swapped stagingRoot must contain ONLY sentinel.txt (no root lock, owner lock, or stage dir).
	swappedEntries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(swappedEntries) != 1 || swappedEntries[0].Name() != "sentinel.txt" {
		names := make([]string, 0, len(swappedEntries))
		for _, e := range swappedEntries {
			names = append(names, e.Name())
		}
		t.Fatalf("swapped stagingRoot was touched: entries=%v, want [sentinel.txt]", names)
	}
	gotSentinel, err := os.ReadFile(filepath.Join(stagingRoot, "sentinel.txt"))
	if err != nil || string(gotSentinel) != "swapped-root-keep" {
		t.Fatalf("swapped sentinel damaged: got=(%q, %v)", gotSentinel, err)
	}

	// Original validated stagingRoot should have received the bound root lock
	// and had the allocated stage dir + owner lock rolled back cleanly.
	origEntries, err := os.ReadDir(origMoved)
	if err != nil {
		t.Fatal(err)
	}
	sawRootLock := false
	for _, entry := range origEntries {
		name := entry.Name()
		if name == stagingRootLockFileName {
			sawRootLock = true
			continue
		}
		if strings.HasPrefix(name, snapshotStageDirPrefix) || strings.HasPrefix(name, stageReapDirPrefix) {
			t.Fatalf("original stagingRoot leaked stage artifact %q after rollback", name)
		}
	}
	if !sawRootLock {
		t.Fatalf("expected root lock to be opened inside original bound stagingRoot handle")
	}
}

func TestStageSnapshot_RejectsInRootRootLockSymlinkBeforeStageAlloc(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	targetPath := filepath.Join(stagingRoot, "in-root-target.txt")
	const sentinel = "do-not-follow-in-root-symlink\n"
	if err := os.WriteFile(targetPath, []byte(sentinel), 0o600); err != nil {
		t.Fatal(err)
	}
	rootLockLink := filepath.Join(stagingRoot, stagingRootLockFileName)
	if err := os.Symlink("in-root-target.txt", rootLockLink); err != nil {
		t.Fatal(err)
	}

	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err == nil {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected StageSnapshotDir to reject in-root root-lock symlink, got staged=%q", staged)
	}
	got, readErr := os.ReadFile(targetPath)
	if readErr != nil || string(got) != sentinel {
		t.Fatalf("in-root symlink target was modified: got=(%q, %v), want %q", got, readErr, sentinel)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), snapshotStageDirPrefix) {
			t.Fatalf("StageSnapshotDir allocated stage dir %q despite in-root root-lock symlink", entry.Name())
		}
	}
}

func TestStageSnapshot_WrapperRmdirFailurePreservesOwnerAndAllowsRetryOrSweep(t *testing.T) {
	t.Run("initial_cleanup_retry", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		var cleanupErrs []error
		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot:    stagingRoot,
			LiveDB:         d,
			OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
		})
		if err != nil {
			t.Fatalf("StageSnapshotDir: %v", err)
		}
		stageRootDir := filepath.Dir(staged)
		lockPath := stageOwnerLockPath(stageRootDir)

		origRmWrap := removeQuarantineWrapperAtFunc
		rmdirErr := errors.New("transient wrapper rmdir failure")
		failOnce := true
		removeQuarantineWrapperAtFunc = func(parentFD int, base string) error {
			if failOnce {
				failOnce = false
				return rmdirErr
			}
			return origRmWrap(parentFD, base)
		}
		t.Cleanup(func() { removeQuarantineWrapperAtFunc = origRmWrap })

		// Call 1 removes stage + .lock, fails wrapper rmdir, reports error, and preserves .owner.
		cleanup()
		if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], rmdirErr) {
			t.Fatalf("expected 1 rmdirErr from call 1, got %v", cleanupErrs)
		}
		if _, statErr := os.Lstat(stageRootDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected stage dir removed, statErr=%v", statErr)
		}
		if _, statErr := os.Lstat(lockPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected owner lock removed, statErr=%v", statErr)
		}
		var reapName, ownerName string
		entries, err := os.ReadDir(stagingRoot)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), stageReapDirPrefix) {
				if strings.HasSuffix(e.Name(), stageReapOwnerSuffix) {
					ownerName = e.Name()
				} else {
					reapName = e.Name()
				}
			}
		}
		if reapName == "" || ownerName != reapName+stageReapOwnerSuffix {
			t.Fatalf("expected both quarantine wrapper and .owner preserved, got reap=%q owner=%q", reapName, ownerName)
		}

		// Call 2 retries wrapper removal and cleans up both wrapper and .owner.
		cleanup()
		if len(cleanupErrs) != 1 {
			t.Fatalf("expected no error on retry cleanup, got %v", cleanupErrs)
		}
		for _, gone := range []string{filepath.Join(stagingRoot, reapName), filepath.Join(stagingRoot, ownerName)} {
			if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
				t.Fatalf("expected %q removed on retry cleanup, statErr=%v", gone, statErr)
			}
		}
	})

	t.Run("initial_cleanup_recovered_by_sweep", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		var cleanupErrs []error
		_, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot:    stagingRoot,
			LiveDB:         d,
			OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
		})
		if err != nil {
			t.Fatalf("StageSnapshotDir: %v", err)
		}

		origRmWrap := removeQuarantineWrapperAtFunc
		rmdirErr := errors.New("transient wrapper rmdir failure for sweep")
		failOnce := true
		removeQuarantineWrapperAtFunc = func(parentFD int, base string) error {
			if failOnce {
				failOnce = false
				return rmdirErr
			}
			return origRmWrap(parentFD, base)
		}
		t.Cleanup(func() { removeQuarantineWrapperAtFunc = origRmWrap })

		cleanup()
		if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], rmdirErr) {
			t.Fatalf("expected 1 rmdirErr, got %v", cleanupErrs)
		}

		// Sweeper must recover the leftover empty wrapper + preserved .owner.
		if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		entries, err := os.ReadDir(stagingRoot)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), stageReapDirPrefix) {
				t.Fatalf("expected sweeper to remove leftover quarantine artifact %q", e.Name())
			}
		}
	})

	t.Run("finish_quarantined_stage_missing_preserves_owner", func(t *testing.T) {
		stagingRoot := t.TempDir()
		nonce, err := newStageNonce()
		if err != nil {
			t.Fatal(err)
		}
		reapBase := stageReapDirPrefix + nonce + "-0"
		reapDir := filepath.Join(stagingRoot, reapBase)
		if err := os.Mkdir(reapDir, 0o700); err != nil {
			t.Fatal(err)
		}
		reapInfo, err := os.Lstat(reapDir)
		if err != nil {
			t.Fatal(err)
		}
		reapSys := reapInfo.Sys().(*syscall.Stat_t)
		ownerPath := stageReapOwnerPath(reapDir)
		rec := stageReapOwnerRecord{
			reapDev:   uint64(reapSys.Dev),
			reapIno:   uint64(reapSys.Ino),
			stageDev:  uint64(reapSys.Dev),
			stageIno:  uint64(reapSys.Ino) + 999,
			stageBase: snapshotStageDirPrefix + "missing",
			nonce:     nonce,
		}
		if err := os.WriteFile(ownerPath, []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
			t.Fatal(err)
		}

		origRmWrap := removeQuarantineWrapperAtFunc
		rmdirErr := errors.New("stage-missing wrapper rmdir busy")
		failOnce := true
		removeQuarantineWrapperAtFunc = func(parentFD int, base string) error {
			if failOnce {
				failOnce = false
				return rmdirErr
			}
			return origRmWrap(parentFD, base)
		}
		t.Cleanup(func() { removeQuarantineWrapperAtFunc = origRmWrap })

		res, err := finishQuarantinedStageRemovalUnix(reapDir, "stage", reapInfo, nil, nonce, true, nil)
		if !errors.Is(err, rmdirErr) {
			t.Fatalf("expected rmdirErr, got %v", err)
		}
		if !res.absent || !res.lockRemoved || res.reapDir != reapDir || res.reapDirInfo == nil {
			t.Fatalf("expected pending wrapper identity retained, got %+v", res)
		}
		if _, statErr := os.Lstat(reapDir); statErr != nil {
			t.Fatalf("expected wrapper preserved after rmdir failure, statErr=%v", statErr)
		}
		if _, statErr := os.Lstat(ownerPath); statErr != nil {
			t.Fatalf("expected .owner preserved after rmdir failure, statErr=%v", statErr)
		}

		// Retry succeeds and removes both wrapper and .owner.
		if err := removeQuarantineWrapperAndOwner(res.reapDir, res.reapDirInfo); err != nil {
			t.Fatalf("removeQuarantineWrapperAndOwner retry: %v", err)
		}
		for _, gone := range []string{reapDir, ownerPath} {
			if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
				t.Fatalf("expected %q removed on retry, statErr=%v", gone, statErr)
			}
		}
	})

	t.Run("lockless_error_path_retains_retry_cleanup", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		origRmWrap := removeQuarantineWrapperAtFunc
		rmdirErr := errors.New("lockless wrapper rmdir failure")
		var retainedWrapBase string
		failOnce := true
		removeQuarantineWrapperAtFunc = func(parentFD int, name string) error {
			if failOnce {
				failOnce = false
				retainedWrapBase = name
				return rmdirErr
			}
			return origRmWrap(parentFD, name)
		}
		t.Cleanup(func() { removeQuarantineWrapperAtFunc = origRmWrap })

		// StagingRoot = os.TempDir() uses lockless staging; MaxBytes=1 forces an
		// error-path cleanup so cleanupOnError must return retryable cleanup.
		staged, retryCleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: os.TempDir(),
			LiveDB:      d,
			MaxBytes:    1,
		})
		if err == nil {
			if retryCleanup != nil {
				retryCleanup()
			}
			t.Fatalf("expected StageSnapshotDir to fail budget check, got staged=%q", staged)
		}
		if retryCleanup == nil {
			t.Fatal("expected non-nil retry cleanup for lockless stage when wrapper rmdir fails")
		}
		if retainedWrapBase == "" {
			t.Fatal("expected injected wrapper rmdir hook to fire")
		}
		resolvedTmp, err := canonicalizeStagingRoot(os.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		wrapPath := filepath.Join(resolvedTmp, retainedWrapBase)
		if _, statErr := os.Lstat(wrapPath); statErr != nil {
			t.Fatalf("expected lockless wrapper %q still present before retry cleanup, statErr=%v", wrapPath, statErr)
		}
		retryCleanup()
		if _, statErr := os.Lstat(wrapPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected lockless wrapper %q removed on retry cleanup, statErr=%v", wrapPath, statErr)
		}
	})
}

func TestSweepStaleSnapshotStageDirs_StaysBoundToLockedStagingRootOnPathSwap(t *testing.T) {
	base := t.TempDir()
	stagingRoot := filepath.Join(base, "stage-root")
	origMoved := stagingRoot + ".orig"
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	makeStaleArtifacts := func(t *testing.T, root, stageSuffix string) (stageDir, lockPath, reapDir, ownerPath string) {
		t.Helper()
		stageDir = filepath.Join(root, snapshotStageDirPrefix+stageSuffix)
		if err := os.Mkdir(stageDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(stageDir, "payload.bin"), []byte("stale"), 0o600); err != nil {
			t.Fatal(err)
		}
		nonce, _, unlock, err := acquireStageDirLock(stageDir)
		if err != nil {
			t.Fatalf("acquireStageDirLock(%q): %v", stageDir, err)
		}
		unlock()
		lockPath = stageOwnerLockPath(stageDir)

		reapNonce, err := newStageNonce()
		if err != nil {
			t.Fatal(err)
		}
		reapDir = filepath.Join(root, stageReapDirPrefix+reapNonce+"-0")
		if err := os.Mkdir(reapDir, 0o700); err != nil {
			t.Fatal(err)
		}
		reapInfo, err := os.Lstat(reapDir)
		if err != nil {
			t.Fatal(err)
		}
		reapSys := reapInfo.Sys().(*syscall.Stat_t)
		rec := stageReapOwnerRecord{
			reapDev:   uint64(reapSys.Dev),
			reapIno:   uint64(reapSys.Ino),
			stageDev:  uint64(reapSys.Dev),
			stageIno:  uint64(reapSys.Ino) + 12345,
			stageBase: snapshotStageDirPrefix + "gone-" + stageSuffix,
			nonce:     reapNonce,
		}
		_ = nonce
		ownerPath = stageReapOwnerPath(reapDir)
		if err := os.WriteFile(ownerPath, []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
			t.Fatal(err)
		}
		return stageDir, lockPath, reapDir, ownerPath
	}

	origStage, origLock, origReap, origOwner := makeStaleArtifacts(t, stagingRoot, "orig")

	var (
		swappedStage string
		swappedLock  string
		swappedReap  string
		swappedOwner string
	)
	origHook := afterSweepAcquireRootLockHook
	swapped := false
	afterSweepAcquireRootLockHook = func(lockedRoot string) {
		if swapped {
			return
		}
		swapped = true
		if err := os.Rename(lockedRoot, origMoved); err != nil {
			t.Errorf("rename lockedRoot aside: %v", err)
			return
		}
		if err := os.Mkdir(lockedRoot, 0o700); err != nil {
			t.Errorf("mkdir swapped stagingRoot: %v", err)
			return
		}
		// Populate the replacement root with both a stage dir + .lock and an
		// empty quarantine wrapper + .owner (simulating an active cleanup in
		// the replacement root before its Renameat).
		swappedStage, swappedLock, swappedReap, swappedOwner = makeStaleArtifacts(t, lockedRoot, "swapped")
	}
	t.Cleanup(func() {
		afterSweepAcquireRootLockHook = origHook
		_ = os.RemoveAll(origMoved)
	})

	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
	}
	if removed != 1 {
		t.Fatalf("expected 1 stale stage removed from locked original root, got %d", removed)
	}

	// Original locked root (moved to origMoved) must have been swept completely.
	for _, rel := range []string{
		filepath.Base(origStage),
		filepath.Base(origLock),
		filepath.Base(origReap),
		filepath.Base(origOwner),
	} {
		p := filepath.Join(origMoved, rel)
		if _, statErr := os.Lstat(p); !os.IsNotExist(statErr) {
			t.Fatalf("expected original locked root artifact %q swept, statErr=%v", p, statErr)
		}
	}

	// Swapped replacement root must be 100% untouched.
	for _, kept := range []string{swappedStage, swappedLock, swappedReap, swappedOwner} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Fatalf("swapped replacement root artifact %q was touched/removed: statErr=%v", kept, statErr)
		}
	}
}

func TestSweepStaleSnapshotStageDirs_PendingDirOwnershipAndNonRecursive(t *testing.T) {
	createOwnedPending := func(t *testing.T, stagingRoot, id string, withEmptyData bool) (pendingDir, lockPath string, unlock func()) {
		t.Helper()
		rootHandle, err := os.OpenRoot(stagingRoot)
		if err != nil {
			t.Fatal(err)
		}
		defer rootHandle.Close()
		pendingBase := snapshotStagePendingDirPrefix + id
		finalBase := snapshotStageDirPrefix + id
		if err := rootHandle.Mkdir(pendingBase, 0o700); err != nil {
			t.Fatal(err)
		}
		candRoot, err := rootHandle.OpenRoot(pendingBase)
		if err != nil {
			t.Fatal(err)
		}
		defer candRoot.Close()
		_, _, _, unlock, err = acquireStageDirLockInRoot(rootHandle, finalBase, candRoot)
		if err != nil {
			t.Fatalf("acquireStageDirLockInRoot(%q): %v", finalBase, err)
		}
		if withEmptyData {
			if err := candRoot.Mkdir("data", 0o700); err != nil {
				unlock()
				t.Fatal(err)
			}
		}
		return filepath.Join(stagingRoot, pendingBase), filepath.Join(stagingRoot, finalBase+".lock"), unlock
	}

	t.Run("reclaims_owned_pending_dir_with_optional_empty_data_and_lock", func(t *testing.T) {
		stagingRoot := filepath.Join(t.TempDir(), "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		p1, l1, u1 := createOwnedPending(t, stagingRoot, "nodata", false)
		u1()
		p2, l2, u2 := createOwnedPending(t, stagingRoot, "emptydata", true)
		u2()

		removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
		if err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if removed != 2 {
			t.Fatalf("expected 2 owned pending dirs reclaimed, got %d", removed)
		}
		for _, gone := range []string{p1, l1, p2, l2} {
			if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
				t.Fatalf("expected %q reclaimed, statErr=%v", gone, statErr)
			}
		}
	})

	t.Run("preserves_unmarked_pending_dirs_empty_and_populated", func(t *testing.T) {
		stagingRoot := filepath.Join(t.TempDir(), "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		emptyUnmarked := filepath.Join(stagingRoot, snapshotStagePendingDirPrefix+"empty")
		if err := os.MkdirAll(emptyUnmarked, 0o700); err != nil {
			t.Fatal(err)
		}
		userUnmarked := filepath.Join(stagingRoot, snapshotStagePendingDirPrefix+"userdata")
		if err := os.MkdirAll(userUnmarked, 0o700); err != nil {
			t.Fatal(err)
		}
		userFile := filepath.Join(userUnmarked, "keep.txt")
		if err := os.WriteFile(userFile, []byte("precious"), 0o600); err != nil {
			t.Fatal(err)
		}
		outsideDir := t.TempDir()
		pendingSymlink := filepath.Join(stagingRoot, snapshotStagePendingDirPrefix+"symlink")
		if err := os.Symlink(outsideDir, pendingSymlink); err != nil {
			t.Fatal(err)
		}

		removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
		if err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if removed != 0 {
			t.Fatalf("expected 0 unmarked pending dirs removed, got %d", removed)
		}
		for _, kept := range []string{emptyUnmarked, userUnmarked, userFile, pendingSymlink, outsideDir} {
			if _, statErr := os.Lstat(kept); statErr != nil {
				t.Fatalf("expected %q preserved, statErr=%v", kept, statErr)
			}
		}
	})

	t.Run("preserves_owned_pending_dir_with_unexpected_entries_or_nonempty_data", func(t *testing.T) {
		stagingRoot := filepath.Join(t.TempDir(), "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		pExtra, lExtra, uExtra := createOwnedPending(t, stagingRoot, "extra", false)
		uExtra()
		extraFile := filepath.Join(pExtra, "unexpected.txt")
		if err := os.WriteFile(extraFile, []byte("keep-extra"), 0o600); err != nil {
			t.Fatal(err)
		}

		pData, lData, uData := createOwnedPending(t, stagingRoot, "nonemptydata", true)
		uData()
		dataFile := filepath.Join(pData, "data", "keep.txt")
		if err := os.WriteFile(dataFile, []byte("keep-data"), 0o600); err != nil {
			t.Fatal(err)
		}

		removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
		if err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if removed != 0 {
			t.Fatalf("expected 0 unexpectedly populated pending dirs removed, got %d", removed)
		}
		for _, kept := range []string{
			pExtra, extraFile, filepath.Join(pExtra, stageNonceFileName), lExtra,
			pData, dataFile, filepath.Join(pData, stageNonceFileName), lData,
		} {
			if _, statErr := os.Lstat(kept); statErr != nil {
				t.Fatalf("expected %q preserved (no recursive delete), statErr=%v", kept, statErr)
			}
		}
	})

	t.Run("preserves_actively_flocked_pending_dir", func(t *testing.T) {
		stagingRoot := filepath.Join(t.TempDir(), "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		pBusy, lBusy, uBusy := createOwnedPending(t, stagingRoot, "busy", true)
		defer uBusy()

		removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
		if err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if removed != 0 {
			t.Fatalf("expected 0 actively flocked pending dirs removed, got %d", removed)
		}
		for _, kept := range []string{pBusy, lBusy} {
			if _, statErr := os.Lstat(kept); statErr != nil {
				t.Fatalf("expected actively flocked %q preserved, statErr=%v", kept, statErr)
			}
		}
	})
}

func TestStageSnapshot_PostRenamePublishSyncFailureRollback(t *testing.T) {
	t.Run("rolls_back_final_dir_and_lock", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}

		origPub := publishPendingStageDirInRootFunc
		syncErr := errors.New("injected parent dir sync failure after rename")
		publishPendingStageDirInRootFunc = func(stagingRootHandle *os.Root, pendingBase, finalBase string, expectedInfo os.FileInfo) (bool, error) {
			published, err := origPub(stagingRootHandle, pendingBase, finalBase, expectedInfo)
			if err != nil {
				return published, err
			}
			return true, syncErr
		}
		t.Cleanup(func() { publishPendingStageDirInRootFunc = origPub })

		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
		})
		if err == nil {
			if cleanup != nil {
				cleanup()
			}
			t.Fatalf("expected StageSnapshotDir to fail on publish sync error, got staged=%q", staged)
		}
		if !errors.Is(err, syncErr) {
			t.Fatalf("expected syncErr, got %v", err)
		}
		entries, readErr := os.ReadDir(stagingRoot)
		if readErr != nil {
			t.Fatal(readErr)
		}
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, snapshotStageDirPrefix) || strings.HasPrefix(name, stageReapDirPrefix) {
				t.Fatalf("expected clean rollback after post-rename sync failure, leaked %q", name)
			}
		}
	})

	t.Run("retains_ownership_on_rollback_failure_and_sweep_recovers", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}

		origPub := publishPendingStageDirInRootFunc
		syncErr := errors.New("injected parent dir sync failure with failing rollback")
		var publishedFinalBase string
		publishPendingStageDirInRootFunc = func(stagingRootHandle *os.Root, pendingBase, finalBase string, expectedInfo os.FileInfo) (bool, error) {
			published, err := origPub(stagingRootHandle, pendingBase, finalBase, expectedInfo)
			if err != nil {
				return published, err
			}
			publishedFinalBase = finalBase
			return true, syncErr
		}
		t.Cleanup(func() { publishPendingStageDirInRootFunc = origPub })

		origRmDir := removeStageDirAtFunc
		failOnce := true
		removeStageDirAtFunc = func(parentFD int, name string) error {
			if failOnce {
				failOnce = false
				return errors.New("injected rollback rmdir failure")
			}
			return origRmDir(parentFD, name)
		}
		t.Cleanup(func() { removeStageDirAtFunc = origRmDir })

		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
		})
		if err == nil {
			if cleanup != nil {
				cleanup()
			}
			t.Fatalf("expected StageSnapshotDir to fail, got staged=%q", staged)
		}
		if !errors.Is(err, syncErr) {
			t.Fatalf("expected syncErr, got %v", err)
		}
		if publishedFinalBase == "" {
			t.Fatal("expected publish hook to record finalBase")
		}
		// Sibling owner lock must still be retained while rollback did not finish.
		lockPath := filepath.Join(stagingRoot, publishedFinalBase+".lock")
		if _, statErr := os.Lstat(lockPath); statErr != nil {
			t.Fatalf("expected sibling owner lock retained after failed rollback, statErr=%v", statErr)
		}

		// Subsequent sweeper pass must recover everything cleanly.
		removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
		if sweepErr != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", sweepErr)
		}
		if removed != 1 {
			t.Fatalf("expected sweeper to recover 1 published stage, got %d", removed)
		}
		entries, readErr := os.ReadDir(stagingRoot)
		if readErr != nil {
			t.Fatal(readErr)
		}
		for _, e := range entries {
			name := e.Name()
			if strings.HasPrefix(name, snapshotStageDirPrefix) || strings.HasPrefix(name, stageReapDirPrefix) {
				t.Fatalf("expected sweeper to clean all artifacts, remaining %q", name)
			}
		}
	})
}

func TestSweepStaleSnapshotStageDirs_OrphanLockRequiresValidMarker(t *testing.T) {
	t.Run("preserves_empty_partial_malformed_and_unrelated_locks", func(t *testing.T) {
		stagingRoot := filepath.Join(t.TempDir(), "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		preserved := map[string]string{
			snapshotStageDirPrefix + "empty.lock":     "",
			snapshotStageDirPrefix + "onebyte.lock":   "t",
			snapshotStageDirPrefix + "partial.lock":   "treedb-objstore-stage",
			snapshotStageDirPrefix + "malformed.lock": stageOwnerMarkerPrefix + "dir=1:2\nnon",
			snapshotStageDirPrefix + "extra.lock":     stageOwnerMarkerPrefix + "dir=1:2\nnonce=0123456789abcdef0123456789abcdef\nextra\n",
			snapshotStageDirPrefix + "unrelated.lock": "unrelated-user-file\n",
		}
		for name, body := range preserved {
			if err := os.WriteFile(filepath.Join(stagingRoot, name), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
		}

		removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
		if err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if removed != 0 {
			t.Fatalf("expected 0 removed, got %d", removed)
		}
		for name, wantBody := range preserved {
			got, readErr := os.ReadFile(filepath.Join(stagingRoot, name))
			if readErr != nil || string(got) != wantBody {
				t.Fatalf("expected %q preserved intact, got=(%q, %v)", name, string(got), readErr)
			}
		}
	})

	t.Run("reclaims_complete_valid_orphan_lock_when_no_dir_exists", func(t *testing.T) {
		stagingRoot := filepath.Join(t.TempDir(), "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		validMarker := stageOwnerMarkerPrefix + "dir=1:2\nnonce=0123456789abcdef0123456789abcdef\n"
		orphanLock := filepath.Join(stagingRoot, snapshotStageDirPrefix+"orphan.lock")
		if err := os.WriteFile(orphanLock, []byte(validMarker), 0o600); err != nil {
			t.Fatal(err)
		}
		// Actively flocked valid orphan lock must remain preserved.
		busyLock := filepath.Join(stagingRoot, snapshotStageDirPrefix+"busy.lock")
		busyF, err := os.OpenFile(busyLock, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := busyF.WriteString(validMarker); err != nil {
			_ = busyF.Close()
			t.Fatal(err)
		}
		if err := syscall.Flock(int(busyF.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = busyF.Close()
			t.Fatal(err)
		}
		defer func() {
			_ = syscall.Flock(int(busyF.Fd()), syscall.LOCK_UN)
			_ = busyF.Close()
		}()

		if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if _, statErr := os.Lstat(orphanLock); !os.IsNotExist(statErr) {
			t.Fatalf("expected unlocked valid orphan lock removed, statErr=%v", statErr)
		}
		if _, statErr := os.Lstat(busyLock); statErr != nil {
			t.Fatalf("expected actively flocked lock preserved, statErr=%v", statErr)
		}
	})

	t.Run("normal_stage_publishes_final_with_complete_metadata_and_no_pending", func(t *testing.T) {
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		stagingRoot := filepath.Join(base, "stage-root")
		if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
			LiveDB:      d,
		})
		if err != nil {
			t.Fatalf("StageSnapshotDir: %v", err)
		}
		defer cleanup()

		stageRootDir := filepath.Dir(staged)
		stageBase := filepath.Base(stageRootDir)
		if !strings.HasPrefix(stageBase, snapshotStageDirPrefix) || strings.HasPrefix(stageBase, snapshotStagePendingDirPrefix) {
			t.Fatalf("expected published final stage name, got %q", stageBase)
		}
		entries, err := os.ReadDir(stagingRoot)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), snapshotStagePendingDirPrefix) {
				t.Fatalf("unexpected pending stage artifact %q left after publish", e.Name())
			}
		}
		stageInfo, err := os.Lstat(stageRootDir)
		if err != nil {
			t.Fatal(err)
		}
		nonceBytes, err := os.ReadFile(filepath.Join(stageRootDir, stageNonceFileName))
		if err != nil {
			t.Fatalf("read stage nonce: %v", err)
		}
		nonce := strings.TrimSpace(string(nonceBytes))
		wantMarker, ok := formatStageOwnerMarker(stageInfo, nonce)
		if !ok {
			t.Fatal("formatStageOwnerMarker failed")
		}
		gotMarker, err := os.ReadFile(stageOwnerLockPath(stageRootDir))
		if err != nil {
			t.Fatalf("read stage owner lock: %v", err)
		}
		if string(gotMarker) != wantMarker {
			t.Fatalf("published owner lock mismatch: got=%q want=%q", string(gotMarker), wantMarker)
		}
	})
}

func TestPublishPendingStageDirInRoot_FailsClosedWhenNoReplaceUnsupported(t *testing.T) {
	stagingRoot := filepath.Join(t.TempDir(), "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	pendingBase := snapshotStagePendingDirPrefix + "noreplace"
	finalBase := snapshotStageDirPrefix + "noreplace"
	pendingDir := filepath.Join(stagingRoot, pendingBase)
	finalDir := filepath.Join(stagingRoot, finalBase)
	if err := os.Mkdir(pendingDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pendingDir, "pending.txt"), []byte("pending"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(finalDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(finalDir, "existing.txt"), []byte("keep-final"), 0o600); err != nil {
		t.Fatal(err)
	}
	pendingInfo, err := os.Lstat(pendingDir)
	if err != nil {
		t.Fatal(err)
	}
	rootHandle, err := os.OpenRoot(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer rootHandle.Close()

	origRename := renameatNoReplaceFunc
	renameatNoReplaceFunc = func(int, string, int, string) error {
		return errors.ErrUnsupported
	}
	t.Cleanup(func() { renameatNoReplaceFunc = origRename })

	published, err := publishPendingStageDirInRoot(rootHandle, pendingBase, finalBase, pendingInfo)
	if published || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("publishPendingStageDirInRoot = (%t, %v), want (false, errors.ErrUnsupported)", published, err)
	}
	gotPending, readErr := os.ReadFile(filepath.Join(pendingDir, "pending.txt"))
	if readErr != nil || string(gotPending) != "pending" {
		t.Fatalf("pending dir was moved/damaged: got=(%q, %v)", string(gotPending), readErr)
	}
	gotFinal, readErr := os.ReadFile(filepath.Join(finalDir, "existing.txt"))
	if readErr != nil || string(gotFinal) != "keep-final" {
		t.Fatalf("existing final dir was replaced/damaged: got=(%q, %v)", string(gotFinal), readErr)
	}
}

func TestAcquireSharedSourceLockInRoot_RejectsFIFOWithoutBlocking(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	lockFIFO := filepath.Join(dbDir, snapshotStageLockFileName)
	if err := unix.Mkfifo(lockFIFO, 0o600); err != nil {
		t.Fatalf("Mkfifo(%q): %v", lockFIFO, err)
	}
	srcRoot, err := os.OpenRoot(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	defer srcRoot.Close()
	srcInfo, err := srcRoot.Stat(".")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Direct acquireSharedSourceLockInRoot must reject the FIFO promptly without blocking.
	doneDirect := make(chan error, 1)
	go func() {
		rel, locked, missing, err := acquireSharedSourceLockInRoot(srcRoot, dbDir, srcInfo, snapshotStageLockFileName)
		if rel != nil {
			rel()
		}
		if locked || missing {
			doneDirect <- errors.New("unexpected locked or missing result for FIFO LOCK")
			return
		}
		doneDirect <- err
	}()
	select {
	case err := <-doneDirect:
		if err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Fatalf("expected non-regular-file error for FIFO LOCK, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("acquireSharedSourceLockInRoot blocked on FIFO LOCK")
	}

	// 2. StageSnapshotDir must also fail promptly without blocking on the FIFO LOCK.
	doneStage := make(chan error, 1)
	go func() {
		_, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
		})
		if cleanup != nil {
			cleanup()
		}
		doneStage <- err
	}()
	select {
	case err := <-doneStage:
		if err == nil || !strings.Contains(err.Error(), "not a regular file") {
			t.Fatalf("expected StageSnapshotDir non-regular-file error for FIFO LOCK, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("StageSnapshotDir blocked on FIFO LOCK")
	}
}

func TestSweepQuarantinedPendingStage_RecoversAfterNonceUnlinked(t *testing.T) {
	stagingRoot := t.TempDir()
	nonce, err := newStageNonce()
	if err != nil {
		t.Fatal(err)
	}
	finalBase := snapshotStageDirPrefix + "crashpending1"
	lockPath := filepath.Join(stagingRoot, finalBase+".lock")
	reapDir := filepath.Join(stagingRoot, stageReapDirPrefix+nonce+"-0")
	stageDir := filepath.Join(reapDir, "stage")
	// Simulate crash AFTER unlinking .treedb-stage-nonce inside quarantined stage
	// (only empty stage dir remains inside the mode=pending quarantine wrapper).
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(reapDir)
	if err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(stageDir)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := formatStageOwnerMarker(stageInfo, nonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(lockPath, []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}
	reapSt := reapInfo.Sys().(*syscall.Stat_t)
	stageSt := stageInfo.Sys().(*syscall.Stat_t)
	rec := stageReapOwnerRecord{
		reapDev:      uint64(reapSt.Dev),
		reapIno:      uint64(reapSt.Ino),
		stageDev:     uint64(stageSt.Dev),
		stageIno:     uint64(stageSt.Ino),
		stageBase:    finalBase,
		nonce:        nonce,
		nonRecursive: true,
	}
	ownerPath := stageReapOwnerPath(reapDir)
	if err := os.WriteFile(ownerPath, []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		t.Fatal(err)
	}

	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
	}
	if removed != 1 {
		t.Fatalf("removed=%d, want 1", removed)
	}
	for _, p := range []string{stageDir, reapDir, ownerPath, lockPath} {
		if _, statErr := os.Lstat(p); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q to be removed after pending quarantine recovery, statErr=%v", p, statErr)
		}
	}
}

func TestRemovePendingStageDirViaQuarantine_PreservesReplacedEntry(t *testing.T) {
	stagingRoot := t.TempDir()
	nonce, err := newStageNonce()
	if err != nil {
		t.Fatal(err)
	}
	id := "replacepending1"
	pendingBase := snapshotStagePendingDirPrefix + id
	finalBase := snapshotStageDirPrefix + id
	pendingPath := filepath.Join(stagingRoot, pendingBase)
	lockPath := filepath.Join(stagingRoot, finalBase+".lock")
	if err := os.Mkdir(pendingPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pendingPath, stageNonceFileName), []byte(nonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pendingInfo, err := os.Lstat(pendingPath)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := formatStageOwnerMarker(pendingInfo, nonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(lockPath, []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}

	asidePath := filepath.Join(stagingRoot, "moved-original-pending")
	sentinelName := "user-important-file.txt"
	origHook := beforePendingReapMove
	beforePendingReapMove = func(parentFD int, base string) {
		if base != pendingBase {
			return
		}
		if err := os.Rename(pendingPath, asidePath); err != nil {
			t.Errorf("rename original pending aside: %v", err)
			return
		}
		if err := os.Mkdir(pendingPath, 0o700); err != nil {
			t.Errorf("mkdir replacement pending: %v", err)
			return
		}
		if err := os.WriteFile(filepath.Join(pendingPath, sentinelName), []byte("keep-me"), 0o600); err != nil {
			t.Errorf("write sentinel: %v", err)
		}
	}
	t.Cleanup(func() { beforePendingReapMove = origHook })

	rootHandle, err := os.OpenRoot(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer rootHandle.Close()

	removed, retainedBase, rmErr := removePendingStageDirInRoot(rootHandle, stagingRoot, pendingBase, pendingInfo)
	if rmErr == nil {
		t.Fatal("expected error when pendingBase was replaced before quarantine move")
	}
	if removed {
		t.Fatal("expected removed=false when pendingBase was replaced")
	}
	if retainedBase != finalBase {
		t.Fatalf("retainedBase=%q, want %q", retainedBase, finalBase)
	}
	got, readErr := os.ReadFile(filepath.Join(pendingPath, sentinelName))
	if readErr != nil {
		t.Fatalf("expected replacement directory and sentinel file to be restored intact: %v", readErr)
	}
	if string(got) != "keep-me" {
		t.Fatalf("sentinel content=%q, want keep-me", string(got))
	}
	if _, lockStatErr := os.Lstat(lockPath); lockStatErr != nil {
		t.Fatalf("expected original lock %q to remain untouched: %v", lockPath, lockStatErr)
	}
}

func TestSweepQuarantinedPendingStage_PreservesUnexpectedExtraFile(t *testing.T) {
	stagingRoot := t.TempDir()
	nonce, err := newStageNonce()
	if err != nil {
		t.Fatal(err)
	}
	finalBase := snapshotStageDirPrefix + "extrapending1"
	lockPath := filepath.Join(stagingRoot, finalBase+".lock")
	reapDir := filepath.Join(stagingRoot, stageReapDirPrefix+nonce+"-0")
	stageDir := filepath.Join(reapDir, "stage")
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stageDir, stageNonceFileName), []byte(nonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	extraFile := filepath.Join(stageDir, "unexpected-extra.txt")
	if err := os.WriteFile(extraFile, []byte("do-not-delete"), 0o600); err != nil {
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(reapDir)
	if err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(stageDir)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := formatStageOwnerMarker(stageInfo, nonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(lockPath, []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}
	reapSt := reapInfo.Sys().(*syscall.Stat_t)
	stageSt := stageInfo.Sys().(*syscall.Stat_t)
	rec := stageReapOwnerRecord{
		reapDev:      uint64(reapSt.Dev),
		reapIno:      uint64(reapSt.Ino),
		stageDev:     uint64(stageSt.Dev),
		stageIno:     uint64(stageSt.Ino),
		stageBase:    finalBase,
		nonce:        nonce,
		nonRecursive: true,
	}
	ownerPath := stageReapOwnerPath(reapDir)
	if err := os.WriteFile(ownerPath, []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		t.Fatal(err)
	}

	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
	}
	if removed != 0 {
		t.Fatalf("removed=%d, want 0 for mode=pending quarantine with unexpected extra file", removed)
	}
	got, readErr := os.ReadFile(extraFile)
	if readErr != nil || string(got) != "do-not-delete" {
		t.Fatalf("expected extra file to be preserved untouched, got=%q err=%v", string(got), readErr)
	}
	if _, lockStatErr := os.Lstat(lockPath); lockStatErr != nil {
		t.Fatalf("expected lock %q to remain preserved: %v", lockPath, lockStatErr)
	}
}

func TestStageSnapshot_RejectsFIFOWALWithoutBlockingInPrivateClosedAndSharedLockModes(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	dbDir := filepath.Join(base, "closed-db")
	stagingRoot := filepath.Join(base, "stage-root")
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
	if err := unix.Mkfifo(walPath, 0o600); err != nil {
		t.Fatalf("Mkfifo(wal): %v", err)
	}

	// 1. PrivateClosed staging must fail promptly without blocking on FIFO wal.
	donePrivate := make(chan error, 1)
	go func() {
		_, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
			StagingRoot:   stagingRoot,
			PrivateClosed: true,
		})
		if cleanup != nil {
			cleanup()
		}
		donePrivate <- err
	}()
	select {
	case err := <-donePrivate:
		if err == nil {
			t.Fatal("expected PrivateClosed StageSnapshotDir to reject FIFO wal")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PrivateClosed StageSnapshotDir blocked on FIFO wal")
	}

	// 2. Shared-lock staging (PrepareSnapshot) must also fail promptly without blocking on FIFO wal.
	doneShared := make(chan error, 1)
	go func() {
		_, cleanup, err := StageSnapshotDir(ctx, dbDir, StageDirOptions{
			StagingRoot: stagingRoot,
		})
		if cleanup != nil {
			cleanup()
		}
		doneShared <- err
	}()
	select {
	case err := <-doneShared:
		if err == nil {
			t.Fatal("expected shared-lock StageSnapshotDir to reject FIFO wal")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shared-lock StageSnapshotDir blocked on FIFO wal")
	}
}

func TestSweepPendingStageIncompleteQuarantinePreservesOwnerLock(t *testing.T) {
	stagingRoot := t.TempDir()
	nonce, err := newStageNonce()
	if err != nil {
		t.Fatal(err)
	}
	id := "pendingincomp1"
	pendingBase := snapshotStagePendingDirPrefix + id
	finalBase := snapshotStageDirPrefix + id
	pendingPath := filepath.Join(stagingRoot, pendingBase)
	lockPath := filepath.Join(stagingRoot, finalBase+".lock")
	if err := os.Mkdir(pendingPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pendingPath, stageNonceFileName), []byte(nonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pendingInfo, err := os.Lstat(pendingPath)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := formatStageOwnerMarker(pendingInfo, nonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(lockPath, []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}

	// Inject a transient rmdir failure on the quarantined "stage" directory.
	origRemoveStage := removeStageDirAtFunc
	failRmdir := true
	removeStageDirAtFunc = func(parentFD int, base string) error {
		if failRmdir && base == "stage" {
			return syscall.EBUSY
		}
		return origRemoveStage(parentFD, base)
	}
	t.Cleanup(func() { removeStageDirAtFunc = origRemoveStage })

	// Sweep 1: fails final removal after moving into quarantine; MUST preserve
	// both the quarantine wrapper + .owner AND treedb-snap-<id>.lock (not reaped
	// by the orphan-lock pass in the same sweep).
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err == nil {
		t.Fatal("expected sweep 1 to report transient rmdir error")
	}
	if _, statErr := os.Lstat(lockPath); statErr != nil {
		t.Fatalf("expected owner lock %q preserved after incomplete pending quarantine cleanup: %v", lockPath, statErr)
	}
	reapDir := filepath.Join(stagingRoot, stageReapDirPrefix+nonce+"-0")
	if _, statErr := os.Lstat(reapDir); statErr != nil {
		t.Fatalf("expected quarantine wrapper %q preserved after incomplete cleanup: %v", reapDir, statErr)
	}
	if _, statErr := os.Lstat(stageReapOwnerPath(reapDir)); statErr != nil {
		t.Fatalf("expected quarantine .owner preserved after incomplete cleanup: %v", statErr)
	}

	// Sweep 2 (fault cleared): finishes removing quarantine wrapper, .owner, and lock.
	failRmdir = false
	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if removed != 1 {
		t.Fatalf("sweep 2 removed=%d, want 1", removed)
	}
	for _, gone := range []string{pendingPath, reapDir, stageReapOwnerPath(reapDir), lockPath} {
		if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after sweep 2, statErr=%v", gone, statErr)
		}
	}
}

func TestSweepUnreadableQuarantineOwnerSkipsOrphanLockSweep(t *testing.T) {
	stagingRoot := t.TempDir()
	nonce, err := newStageNonce()
	if err != nil {
		t.Fatal(err)
	}
	finalBase := snapshotStageDirPrefix + "unreadowner1"
	lockPath := filepath.Join(stagingRoot, finalBase+".lock")
	reapDir := filepath.Join(stagingRoot, stageReapDirPrefix+nonce+"-0")
	stageDir := filepath.Join(reapDir, "stage")
	if err := os.MkdirAll(stageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stageDir, stageNonceFileName), []byte(nonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	reapInfo, err := os.Lstat(reapDir)
	if err != nil {
		t.Fatal(err)
	}
	stageInfo, err := os.Lstat(stageDir)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := formatStageOwnerMarker(stageInfo, nonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(lockPath, []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}
	reapSt := reapInfo.Sys().(*syscall.Stat_t)
	stageSt := stageInfo.Sys().(*syscall.Stat_t)
	rec := stageReapOwnerRecord{
		reapDev:      uint64(reapSt.Dev),
		reapIno:      uint64(reapSt.Ino),
		stageDev:     uint64(stageSt.Dev),
		stageIno:     uint64(stageSt.Ino),
		stageBase:    finalBase,
		nonce:        nonce,
		nonRecursive: true,
	}
	ownerPath := stageReapOwnerPath(reapDir)
	if err := os.WriteFile(ownerPath, []byte(formatStageReapOwnerRecord(rec)), 0o600); err != nil {
		t.Fatal(err)
	}

	// Inject a deterministic EACCES error reading .owner (works even if tests run as root).
	origReadOwner := readQuarantineOwnerAtFunc
	failOwnerRead := true
	readQuarantineOwnerAtFunc = func(parentFD int, name, displayPath string, maxBytes int64) ([]byte, bool, error) {
		if failOwnerRead && name == filepath.Base(ownerPath) {
			return nil, false, syscall.EACCES
		}
		return origReadOwner(parentFD, name, displayPath, maxBytes)
	}
	t.Cleanup(func() { readQuarantineOwnerAtFunc = origReadOwner })

	// Sweep 1: MUST report the .owner read error AND skip orphan-lock sweeping
	// so treedb-snap-<id>.lock is preserved.
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err == nil || !errors.Is(err, syscall.EACCES) {
		t.Fatalf("expected sweep 1 to report EACCES reading .owner, got %v", err)
	}
	for _, kept := range []string{stageDir, reapDir, ownerPath, lockPath} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Fatalf("expected %q preserved when .owner is unreadable: %v", kept, statErr)
		}
	}

	// Sweep 2 (readable again): removes quarantined stage, wrapper, .owner, and lock.
	failOwnerRead = false
	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if removed != 1 {
		t.Fatalf("sweep 2 removed=%d, want 1", removed)
	}
	for _, gone := range []string{stageDir, reapDir, ownerPath, lockPath} {
		if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after sweep 2, statErr=%v", gone, statErr)
		}
	}
}

func TestSweepPendingStageSyncFailurePreservesNonceAndLockUntilRetry(t *testing.T) {
	stagingRoot := t.TempDir()
	nonce, err := newStageNonce()
	if err != nil {
		t.Fatal(err)
	}
	id := "pendingsync1"
	pendingBase := snapshotStagePendingDirPrefix + id
	finalBase := snapshotStageDirPrefix + id
	pendingPath := filepath.Join(stagingRoot, pendingBase)
	lockPath := filepath.Join(stagingRoot, finalBase+".lock")
	if err := os.Mkdir(pendingPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pendingPath, stageNonceFileName), []byte(nonce+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pendingInfo, err := os.Lstat(pendingPath)
	if err != nil {
		t.Fatal(err)
	}
	marker, ok := formatStageOwnerMarker(pendingInfo, nonce)
	if !ok {
		t.Fatal("formatStageOwnerMarker failed")
	}
	if err := os.WriteFile(lockPath, []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}

	origSync := syncDirFDFunc
	failSync := true
	syncCalls := 0
	syncDirFDFunc = func(fd int) error {
		syncCalls++
		if failSync {
			return syscall.EIO
		}
		return origSync(fd)
	}
	t.Cleanup(func() { syncDirFDFunc = origSync })

	// Sweep 1: sync fails after moving pendingBase -> .treedb-reap-*/stage;
	// MUST NOT unlink .treedb-stage-nonce or finalBase.lock.
	if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err == nil || !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected sweep 1 to report EIO on directory sync, got %v", err)
	}
	if syncCalls == 0 {
		t.Fatal("expected syncDirFDFunc to be invoked after quarantine rename")
	}
	reapDir := filepath.Join(stagingRoot, stageReapDirPrefix+nonce+"-0")
	quarantinedNonce := filepath.Join(reapDir, "stage", stageNonceFileName)
	for _, kept := range []string{reapDir, stageReapOwnerPath(reapDir), quarantinedNonce, lockPath} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Fatalf("expected %q intact after sync failure: %v", kept, statErr)
		}
	}

	// Sweep 2 (sync restored): finishes removing quarantined stage, wrapper, .owner, and lock.
	failSync = false
	removed, err := SweepStaleSnapshotStageDirs(stagingRoot)
	if err != nil {
		t.Fatalf("sweep 2: %v", err)
	}
	if removed != 1 {
		t.Fatalf("sweep 2 removed=%d, want 1", removed)
	}
	for _, gone := range []string{pendingPath, reapDir, stageReapOwnerPath(reapDir), lockPath} {
		if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after sweep 2, statErr=%v", gone, statErr)
		}
	}
}

func TestWalkRootEntries_RejectsChildReplacedWithFIFOOrSymlinkWithoutBlocking(t *testing.T) {
	t.Run("child_replaced_with_fifo", func(t *testing.T) {
		dir := t.TempDir()
		subDir := filepath.Join(dir, "sub")
		if err := os.MkdirAll(subDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(subDir, "leaf.txt"), []byte("ok"), 0o600); err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()

		done := make(chan error, 1)
		go func() {
			done <- walkRootEntries(context.Background(), root, "", func(relSlash string, entry fs.DirEntry) error {
				if relSlash == "sub" {
					if rmErr := os.RemoveAll(subDir); rmErr != nil {
						return rmErr
					}
					if mkErr := unix.Mkfifo(subDir, 0o600); mkErr != nil {
						return mkErr
					}
				}
				return nil
			})
		}()
		select {
		case err := <-done:
			if !errors.Is(err, errSnapshotSourceChanged) {
				t.Fatalf("expected errSnapshotSourceChanged for FIFO child replacement, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("walkRootEntries blocked on FIFO child directory replacement")
		}
	})

	t.Run("child_replaced_with_symlink", func(t *testing.T) {
		dir := t.TempDir()
		subDir := filepath.Join(dir, "sub")
		otherDir := filepath.Join(dir, "other")
		if err := os.MkdirAll(subDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(otherDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(otherDir, "secret.txt"), []byte("secret"), 0o600); err != nil {
			t.Fatal(err)
		}
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()

		visitedSecret := false
		err = walkRootEntries(context.Background(), root, "", func(relSlash string, entry fs.DirEntry) error {
			if relSlash == "sub" {
				if rmErr := os.RemoveAll(subDir); rmErr != nil {
					return rmErr
				}
				if symErr := os.Symlink(otherDir, subDir); symErr != nil {
					return symErr
				}
			}
			if relSlash == "sub/secret.txt" {
				visitedSecret = true
			}
			return nil
		})
		if !errors.Is(err, errSnapshotSymlink) {
			t.Fatalf("expected errSnapshotSymlink for symlink child replacement, got %v", err)
		}
		if visitedSecret {
			t.Fatal("walkRootEntries traversed into replaced symlink child")
		}
	})
}

func TestStageSnapshot_UnsupportedNoReplaceRenameLeavesNoArtifacts(t *testing.T) {
	cases := []struct {
		name    string
		wantErr error
	}{
		{name: "eopnotsupp", wantErr: unix.EOPNOTSUPP},
		{name: "err_unsupported", wantErr: errors.ErrUnsupported},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			dbDir := filepath.Join(base, "db")
			d := openStagingTestDB(t, dbDir)
			defer func() { _ = d.Close() }()

			stagingRoot := filepath.Join(base, "stage-root")
			if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
				t.Fatal(err)
			}

			origRename := renameatNoReplaceFunc
			renameatNoReplaceFunc = func(int, string, int, string) error {
				return tc.wantErr
			}
			t.Cleanup(func() { renameatNoReplaceFunc = origRename })

			staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
				StagingRoot: stagingRoot,
				LiveDB:      d,
			})
			if err == nil {
				if cleanup != nil {
					cleanup()
				}
				t.Fatalf("expected StageSnapshotDir to fail when no-replace rename returns %v, got staged=%q", tc.wantErr, staged)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error wrapping %v, got %v", tc.wantErr, err)
			}

			entries, readErr := os.ReadDir(stagingRoot)
			if readErr != nil {
				t.Fatal(readErr)
			}
			for _, entry := range entries {
				name := entry.Name()
				if name == stagingRootLockFileName {
					continue
				}
				t.Fatalf("unexpected artifact left in stagingRoot after unsupported no-replace rename failure: %q", name)
			}
		})
	}
}

func TestStageSnapshot_WrapperSyncErrorRollsBackBeforePublish(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	origSync := syncDirFDFunc
	syncCalls := 0
	syncDirFDFunc = func(fd int) error {
		syncCalls++
		if syncCalls == 1 {
			return syscall.EIO
		}
		return origSync(fd)
	}
	t.Cleanup(func() { syncDirFDFunc = origSync })

	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err == nil {
		if cleanup != nil {
			cleanup()
		}
		t.Fatalf("expected StageSnapshotDir to fail when wrapper sync returns EIO, got staged=%q", staged)
	}
	if !errors.Is(err, syscall.EIO) {
		t.Fatalf("expected syscall.EIO, got %v", err)
	}
	if syncCalls == 0 {
		t.Fatal("expected syncDirFDFunc to be invoked for stage wrapper before publish")
	}

	entries, readErr := os.ReadDir(stagingRoot)
	if readErr != nil {
		t.Fatal(readErr)
	}
	for _, entry := range entries {
		if entry.Name() == stagingRootLockFileName {
			continue
		}
		t.Fatalf("unexpected leftover artifact after wrapper sync rollback: %q", entry.Name())
	}
}

func TestPublishedStageCleanupAndResumedQuarantineSweepSyncBeforeNonceUnlink(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	var cleanupErrs []error
	stageDir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot:    stagingRoot,
		LiveDB:         d,
		OnCleanupError: func(e error) { cleanupErrs = append(cleanupErrs, e) },
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := filepath.Dir(stageDir)
	lockPath := stageOwnerLockPath(stageRootDir)

	origSync := syncDirFDFunc
	failSync := true
	syncDirFDFunc = func(fd int) error {
		if failSync {
			return syscall.EIO
		}
		return origSync(fd)
	}
	t.Cleanup(func() { syncDirFDFunc = origSync })

	// 1. Initial published-stage cleanup fails on directory sync BEFORE unlinking
	// .treedb-stage-nonce; quarantine wrapper, .owner, nonce, and .lock stay intact.
	cleanup()
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], syscall.EIO) {
		t.Fatalf("expected EIO reported to OnCleanupError on initial cleanup sync failure, got %v", cleanupErrs)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	var reapName string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), stageReapDirPrefix) && !strings.HasSuffix(e.Name(), stageReapOwnerSuffix) {
			reapName = e.Name()
			break
		}
	}
	if reapName == "" {
		t.Fatal("expected quarantine wrapper directory after initial cleanup sync failure")
	}
	reapDir := filepath.Join(stagingRoot, reapName)
	quarantinedNonce := filepath.Join(reapDir, "stage", stageNonceFileName)
	for _, kept := range []string{reapDir, stageReapOwnerPath(reapDir), quarantinedNonce, lockPath} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Fatalf("expected %q intact after initial cleanup sync failure: %v", kept, statErr)
		}
	}

	// 2. Retry cleanup while sync still fails -> resumed quarantine path
	// (finishQuarantinedStageRemovalAtFD) must ALSO preserve nonce, .owner, and .lock.
	cleanup()
	if len(cleanupErrs) != 2 || !errors.Is(cleanupErrs[1], syscall.EIO) {
		t.Fatalf("expected second EIO on resumed quarantine sync failure, got %v", cleanupErrs)
	}
	for _, kept := range []string{reapDir, stageReapOwnerPath(reapDir), quarantinedNonce, lockPath} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Fatalf("expected %q intact after resumed quarantine sync failure: %v", kept, statErr)
		}
	}

	// 3. Restore sync -> cleanup completes cleanly and removes wrapper, .owner, and .lock.
	failSync = false
	cleanup()
	if len(cleanupErrs) != 2 {
		t.Fatalf("expected no additional cleanup errors once sync succeeds, got %v", cleanupErrs)
	}
	for _, gone := range []string{stageRootDir, reapDir, stageReapOwnerPath(reapDir), lockPath} {
		if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after sync recovered, statErr=%v", gone, statErr)
		}
	}

	// 4. Also verify resumed quarantine sweep via SweepStaleSnapshotStageDirs syncs
	// before unlinking .treedb-stage-nonce.
	stageDir2, cleanup2, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir #2: %v", err)
	}
	stageRootDir2 := filepath.Dir(stageDir2)
	lockPath2 := stageOwnerLockPath(stageRootDir2)

	failSync = true
	// With OnCleanupError == nil, failed cleanup hands off the flock to sweeper
	// while keeping quarantine wrapper, .owner, nonce, and .lock intact.
	cleanup2()

	entries2, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	var reapName2 string
	for _, e := range entries2 {
		if strings.HasPrefix(e.Name(), stageReapDirPrefix) && !strings.HasSuffix(e.Name(), stageReapOwnerSuffix) {
			reapName2 = e.Name()
			break
		}
	}
	if reapName2 == "" {
		t.Fatal("expected quarantine wrapper after stage #2 sync failure")
	}
	reapDir2 := filepath.Join(stagingRoot, reapName2)
	quarantinedNonce2 := filepath.Join(reapDir2, "stage", stageNonceFileName)

	// Sweep while sync still fails -> must fail with EIO and preserve all artifacts.
	if _, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot); sweepErr == nil || !errors.Is(sweepErr, syscall.EIO) {
		t.Fatalf("expected SweepStaleSnapshotStageDirs to fail with EIO on sync error, got %v", sweepErr)
	}
	for _, kept := range []string{reapDir2, stageReapOwnerPath(reapDir2), quarantinedNonce2, lockPath2} {
		if _, statErr := os.Lstat(kept); statErr != nil {
			t.Fatalf("expected %q intact after sweep sync failure: %v", kept, statErr)
		}
	}

	// Restore sync -> sweep immediately reclaims the quarantined stage!
	failSync = false
	removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
	if sweepErr != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs recovery: %v", sweepErr)
	}
	if removed != 1 {
		t.Fatalf("SweepStaleSnapshotStageDirs removed=%d, want 1", removed)
	}
	for _, gone := range []string{stageRootDir2, reapDir2, stageReapOwnerPath(reapDir2), lockPath2} {
		if _, statErr := os.Lstat(gone); !os.IsNotExist(statErr) {
			t.Fatalf("expected %q removed after recovery sweep, statErr=%v", gone, statErr)
		}
	}
}

func TestStageSnapshot_FailedCleanupWithoutOnCleanupErrorHandsOffToSweeper(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	stageDir, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		// OnCleanupError intentionally nil.
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := filepath.Dir(stageDir)
	lockPath := stageOwnerLockPath(stageRootDir)

	origRemove := removeStageDirAtFunc
	removeStageDirAtFunc = func(int, string) error {
		return errors.New("transient rmdir failure")
	}
	t.Cleanup(func() { removeStageDirAtFunc = origRemove })

	// Invoke cleanup once while removal fails; with OnCleanupError == nil,
	// cleanup must release the sibling flock so the sweeper can reclaim it in
	// the same process.
	cleanup()
	// Duplicate cleanup() call after handoff must be a safe no-op.
	cleanup()

	removeStageDirAtFunc = origRemove

	removed, sweepErr := SweepStaleSnapshotStageDirs(stagingRoot)
	if sweepErr != nil {
		t.Fatalf("SweepStaleSnapshotStageDirs after OnCleanupError==nil failure: %v", sweepErr)
	}
	if removed != 1 {
		t.Fatalf("expected sweeper to reclaim 1 stage in-process after handoff, got %d", removed)
	}
	if _, statErr := os.Lstat(stageRootDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected %q removed after sweep, statErr=%v", stageRootDir, statErr)
	}
	if _, statErr := os.Lstat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected %q removed after sweep, statErr=%v", lockPath, statErr)
	}
}

func TestWalkRootEntries_UnrelatedCWDClassifiesEntriesViaFstatat(t *testing.T) {
	base := t.TempDir()
	rootDir := filepath.Join(base, "src")
	nestedDir := filepath.Join(rootDir, "nested", "deep")
	if err := os.MkdirAll(nestedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	regPath := filepath.Join(nestedDir, "file.bin")
	if err := os.WriteFile(regPath, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(rootDir, "nested", "link.txt")
	if err := os.Symlink("deep/file.bin", linkPath); err != nil {
		t.Fatal(err)
	}
	fifoPath := filepath.Join(rootDir, "nested", "pipe.fifo")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("Mkfifo: %v", err)
	}

	// Switch to an unrelated CWD so any DT_UNKNOWN fallback to os.Lstat(name)
	// relative to CWD would fail with ENOENT.
	t.Chdir(t.TempDir())

	root, err := os.OpenRoot(rootDir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	got := make(map[string]fs.FileMode)
	if err := walkRootEntries(context.Background(), root, "", func(relSlash string, entry fs.DirEntry) error {
		got[relSlash] = entry.Type()
		info, infoErr := entry.Info()
		if infoErr != nil {
			return infoErr
		}
		if info.Name() != entry.Name() || info.Mode().Type() != entry.Type() {
			t.Fatalf("entry %q info mismatch: info=(%q, %v) entry=(%q, %v)", relSlash, info.Name(), info.Mode().Type(), entry.Name(), entry.Type())
		}
		return nil
	}); err != nil {
		t.Fatalf("walkRootEntries: %v", err)
	}

	want := map[string]fs.FileMode{
		"nested":               fs.ModeDir,
		"nested/deep":          fs.ModeDir,
		"nested/deep/file.bin": 0,
		"nested/link.txt":      fs.ModeSymlink,
		"nested/pipe.fifo":     fs.ModeNamedPipe,
	}
	if len(got) != len(want) {
		t.Fatalf("walkRootEntries got %v, want %v", got, want)
	}
	for k, wantType := range want {
		if gotType, ok := got[k]; !ok || gotType != wantType {
			t.Fatalf("walkRootEntries[%q] = (%v, %t), want (%v, true)", k, gotType, ok, wantType)
		}
	}

	// Also verify walking from a non-root startRel ("nested") from unrelated CWD.
	subGot := make(map[string]fs.FileMode)
	if err := walkRootEntries(context.Background(), root, "nested", func(relSlash string, entry fs.DirEntry) error {
		subGot[relSlash] = entry.Type()
		return nil
	}); err != nil {
		t.Fatalf("walkRootEntries(nested): %v", err)
	}
	if subGot["nested/deep/file.bin"] != 0 || subGot["nested/link.txt"] != fs.ModeSymlink || subGot["nested/pipe.fifo"] != fs.ModeNamedPipe {
		t.Fatalf("walkRootEntries(nested) unexpected results: %v", subGot)
	}
}

func TestSweepOrphanedQuarantineOwnerAndUnlinkErrorPropagation(t *testing.T) {
	validNonce := strings.Repeat("a", stageNonceHexLen)
	validOwnerBody := stageReapOwnerHeaderV1 +
		"reap=1:2\nstage=1:3\nbase=" + snapshotStageDirPrefix + "abc\nnonce=" + validNonce + "\n"

	t.Run("reclaims_valid_orphaned_owner_when_wrapper_absent", func(t *testing.T) {
		stagingRoot := t.TempDir()
		ownerPath := filepath.Join(stagingRoot, stageReapDirPrefix+"orphan1"+stageReapOwnerSuffix)
		if err := os.WriteFile(ownerPath, []byte(validOwnerBody), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if _, statErr := os.Lstat(ownerPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected valid orphaned .owner to be reclaimed, statErr=%v", statErr)
		}
	})

	t.Run("preserves_malformed_orphaned_owner", func(t *testing.T) {
		stagingRoot := t.TempDir()
		ownerPath := filepath.Join(stagingRoot, stageReapDirPrefix+"malformed"+stageReapOwnerSuffix)
		if err := os.WriteFile(ownerPath, []byte("not-a-treedb-owner-record\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
		}
		if _, statErr := os.Lstat(ownerPath); statErr != nil {
			t.Fatalf("expected malformed .owner to be preserved, statErr=%v", statErr)
		}
	})

	t.Run("preserves_valid_owner_when_unrelated_entry_exists_at_reapBase", func(t *testing.T) {
		for _, kind := range []string{"file", "dir"} {
			t.Run(kind, func(t *testing.T) {
				stagingRoot := t.TempDir()
				reapBase := stageReapDirPrefix + "replaced-" + kind
				reapPath := filepath.Join(stagingRoot, reapBase)
				ownerPath := filepath.Join(stagingRoot, reapBase+stageReapOwnerSuffix)
				if kind == "file" {
					if err := os.WriteFile(reapPath, []byte("keep-me"), 0o600); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := os.Mkdir(reapPath, 0o700); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.WriteFile(ownerPath, []byte(validOwnerBody), 0o600); err != nil {
					t.Fatal(err)
				}
				if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
					t.Fatalf("SweepStaleSnapshotStageDirs: %v", err)
				}
				if _, statErr := os.Lstat(reapPath); statErr != nil {
					t.Fatalf("expected unrelated %s at reapBase preserved, statErr=%v", kind, statErr)
				}
				if _, statErr := os.Lstat(ownerPath); statErr != nil {
					t.Fatalf("expected .owner preserved while unrelated %s exists at reapBase, statErr=%v", kind, statErr)
				}
			})
		}
	})

	t.Run("propagates_owner_unlink_error_from_removeQuarantineWrapperAndOwnerAt", func(t *testing.T) {
		stagingRoot := t.TempDir()
		reapBase := stageReapDirPrefix + "unlinkerr"
		reapPath := filepath.Join(stagingRoot, reapBase)
		ownerPath := filepath.Join(stagingRoot, reapBase+stageReapOwnerSuffix)
		if err := os.Mkdir(reapPath, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ownerPath, []byte(validOwnerBody), 0o600); err != nil {
			t.Fatal(err)
		}

		parentFD, err := openDirNoFollow(stagingRoot)
		if err != nil {
			t.Fatal(err)
		}
		defer unix.Close(parentFD)

		origUnlinkOwner := removeQuarantineOwnerAtFunc
		removeQuarantineOwnerAtFunc = func(int, string) error {
			return syscall.EIO
		}
		t.Cleanup(func() { removeQuarantineOwnerAtFunc = origUnlinkOwner })

		// Wrapper removal succeeds, .owner unlink returns EIO -> error MUST be returned!
		if err := removeQuarantineWrapperAndOwnerAt(parentFD, reapBase, 0, 0, false, true); !errors.Is(err, syscall.EIO) {
			t.Fatalf("expected syscall.EIO from removeQuarantineWrapperAndOwnerAt, got %v", err)
		}
		if _, statErr := os.Lstat(reapPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected wrapper removed, statErr=%v", statErr)
		}
		if _, statErr := os.Lstat(ownerPath); statErr != nil {
			t.Fatalf("expected .owner still present after EIO unlink error, statErr=%v", statErr)
		}

		// When wrapper is already absent, retry must ALSO propagate EIO on .owner unlink.
		if err := removeQuarantineWrapperAndOwnerAt(parentFD, reapBase, 0, 0, false, true); !errors.Is(err, syscall.EIO) {
			t.Fatalf("expected syscall.EIO on absent-wrapper retry, got %v", err)
		}

		// Clearing the fault lets SweepStaleSnapshotStageDirs reclaim the orphaned .owner cleanly.
		removeQuarantineOwnerAtFunc = origUnlinkOwner
		if _, err := SweepStaleSnapshotStageDirs(stagingRoot); err != nil {
			t.Fatalf("SweepStaleSnapshotStageDirs recovery: %v", err)
		}
		if _, statErr := os.Lstat(ownerPath); !os.IsNotExist(statErr) {
			t.Fatalf("expected orphaned .owner reclaimed by sweeper after fault cleared, statErr=%v", statErr)
		}
	})
}

func TestStageSnapshot_OrphanWrapperRetainedAndRetriedOnRenameAndWrapperFailure(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	var cleanupErrs []error
	// Use os.TempDir() (lockless stage) so retry cleanup is solely responsible
	// for reclaiming both the stage directory and any orphaned quarantine wrapper.
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: os.TempDir(),
		LiveDB:      d,
		OnCleanupError: func(e error) {
			cleanupErrs = append(cleanupErrs, e)
		},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	resolvedTmp, err := canonicalizeStagingRoot(os.TempDir())
	if err != nil {
		cleanup()
		t.Fatal(err)
	}

	origRename := renameStageToQuarantineAtFunc
	origRmWrap := removeQuarantineWrapperAtFunc
	t.Cleanup(func() {
		renameStageToQuarantineAtFunc = origRename
		removeQuarantineWrapperAtFunc = origRmWrap
	})

	renameErr := errors.New("injected quarantine rename failure")
	wrapErr := errors.New("injected orphan wrapper rmdir failure")
	failRename := true
	failOrphanWrap := true
	var orphanWrapBase string

	renameStageToQuarantineAtFunc = func(olddirfd int, oldpath string, newdirfd int, newpath string) error {
		if failRename {
			failRename = false
			return renameErr
		}
		return origRename(olddirfd, oldpath, newdirfd, newpath)
	}
	removeQuarantineWrapperAtFunc = func(parentFD int, name string) error {
		if failOrphanWrap {
			failOrphanWrap = false
			orphanWrapBase = name
			return wrapErr
		}
		return origRmWrap(parentFD, name)
	}

	// First cleanup fails rename AND wrapper removal: stage remains pending and
	// the orphaned quarantine wrapper is retained separately.
	cleanup()
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], renameErr) || !errors.Is(cleanupErrs[0], wrapErr) {
		t.Fatalf("expected joined rename+wrapper errors on first cleanup, got %v", cleanupErrs)
	}
	if orphanWrapBase == "" {
		t.Fatal("expected injected orphan wrapper rmdir hook to fire")
	}
	orphanWrapPath := filepath.Join(resolvedTmp, orphanWrapBase)
	if _, statErr := os.Lstat(staged); statErr != nil {
		t.Fatalf("expected stage dir %q still present after rename failure, statErr=%v", staged, statErr)
	}
	if _, statErr := os.Lstat(orphanWrapPath); statErr != nil {
		t.Fatalf("expected orphaned wrapper %q still present before retry, statErr=%v", orphanWrapPath, statErr)
	}

	// Second cleanup removes the stage AND retries the orphaned wrapper,
	// removing both cleanly with zero errors.
	cleanup()
	if len(cleanupErrs) != 1 {
		t.Fatalf("expected second cleanup to succeed without additional errors, got %v", cleanupErrs)
	}
	if _, statErr := os.Lstat(staged); !os.IsNotExist(statErr) {
		t.Fatalf("expected stage dir %q removed on retry, statErr=%v", staged, statErr)
	}
	if _, statErr := os.Lstat(orphanWrapPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected orphaned wrapper %q removed on retry, statErr=%v", orphanWrapPath, statErr)
	}
}

func TestStageSnapshot_CleanupReplacedRetainedQuarantineWrapperReportsAndPreservesIdentity(t *testing.T) {
	base := t.TempDir()
	dbDir := filepath.Join(base, "db")
	d := openStagingTestDB(t, dbDir)
	defer func() { _ = d.Close() }()

	stagingRoot := filepath.Join(base, "stage-root")
	var cleanupErrs []error
	staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
		StagingRoot: stagingRoot,
		LiveDB:      d,
		OnCleanupError: func(e error) {
			cleanupErrs = append(cleanupErrs, e)
		},
	})
	if err != nil {
		t.Fatalf("StageSnapshotDir: %v", err)
	}
	stageRootDir := filepath.Dir(staged)
	lockPath := stageOwnerLockPath(stageRootDir)

	// Force the first cleanup to quarantine stageRootDir into .treedb-reap-*
	// and fail final rmdir so reapDir/reapEntry/reapDirInfo are retained.
	origRemoveStage := removeStageDirAtFunc
	t.Cleanup(func() { removeStageDirAtFunc = origRemoveStage })
	failOnce := true
	rmdirErr := errors.New("injected quarantined stage rmdir failure")
	removeStageDirAtFunc = func(parentFD int, name string) error {
		if failOnce {
			failOnce = false
			return rmdirErr
		}
		return origRemoveStage(parentFD, name)
	}

	cleanup()
	if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], rmdirErr) {
		t.Fatalf("expected first cleanup to report rmdirErr, got %v", cleanupErrs)
	}

	// Locate the retained quarantine wrapper directory inside stagingRoot.
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatal(err)
	}
	var reapDir string
	for _, e := range entries {
		if e.IsDir() && strings.HasPrefix(e.Name(), stageReapDirPrefix) {
			reapDir = filepath.Join(stagingRoot, e.Name())
			break
		}
	}
	if reapDir == "" {
		t.Fatalf("expected retained quarantine wrapper dir under %q", stagingRoot)
	}

	// Move the real quarantine wrapper aside and place a decoy dir at reapDir.
	reapMoved := reapDir + ".orig"
	if err := os.Rename(reapDir, reapMoved); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(reapMoved) }()
	decoyFile := filepath.Join(reapDir, "keep-quarantine-decoy.txt")
	if err := os.Mkdir(reapDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(decoyFile, []byte("precious-decoy"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Second cleanup MUST report the replaced quarantine wrapper via
	// OnCleanupError, leave the decoy and owner lock untouched, and preserve
	// the saved quarantine identity.
	cleanup()
	if len(cleanupErrs) != 2 || !strings.Contains(cleanupErrs[1].Error(), "quarantine wrapper") {
		t.Fatalf("expected second cleanup to report replaced quarantine wrapper, got %v", cleanupErrs)
	}
	if got, readErr := os.ReadFile(decoyFile); readErr != nil || string(got) != "precious-decoy" {
		t.Fatalf("decoy quarantine wrapper disturbed: got=(%q, %v)", got, readErr)
	}
	if _, statErr := os.Lstat(lockPath); statErr != nil {
		t.Fatalf("expected owner lock preserved when quarantine wrapper replaced, statErr=%v", statErr)
	}

	// Restore the original quarantine wrapper back to reapDir; third cleanup
	// still has the preserved identity and removes everything cleanly!
	decoyMoved := reapDir + ".decoy"
	if err := os.Rename(reapDir, decoyMoved); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(decoyMoved) }()
	if err := os.Rename(reapMoved, reapDir); err != nil {
		t.Fatal(err)
	}
	cleanup()
	if len(cleanupErrs) != 2 {
		t.Fatalf("expected third cleanup after restoring quarantine wrapper to succeed cleanly, got %v", cleanupErrs)
	}
	if _, statErr := os.Lstat(reapDir); !os.IsNotExist(statErr) {
		t.Fatalf("expected restored quarantine wrapper removed on third cleanup, statErr=%v", statErr)
	}
	if _, statErr := os.Lstat(lockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected owner lock removed on third cleanup, statErr=%v", statErr)
	}
}
