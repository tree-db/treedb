//go:build !linux && !darwin

package objstore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestRemoveStageDirContentsThenDirStateOther_WrapperRemovalAndOrphanRetry(t *testing.T) {
	t.Run("fresh_quarantine_wrapper_removal_failure_retains_retry_state", func(t *testing.T) {
		base := t.TempDir()
		stageDir := filepath.Join(base, snapshotStageDirPrefix+"fresh")
		if err := os.Mkdir(stageDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(stageDir, "data.bin"), []byte("payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		stageInfo, err := os.Lstat(stageDir)
		if err != nil {
			t.Fatal(err)
		}

		origRmWrap := removeQuarantineWrapperOtherFunc
		wrapErr := errors.New("injected fresh wrapper remove error")
		failOnce := true
		removeQuarantineWrapperOtherFunc = func(reapDir string, expectedInfo os.FileInfo) error {
			if failOnce {
				failOnce = false
				return wrapErr
			}
			return origRmWrap(reapDir, expectedInfo)
		}
		t.Cleanup(func() { removeQuarantineWrapperOtherFunc = origRmWrap })

		res, err := removeStageDirContentsThenDirState(stageDir, stageInfo, "", "", "", nil, nil)
		if !errors.Is(err, wrapErr) {
			t.Fatalf("expected wrapErr, got %v", err)
		}
		if !res.removed || !res.lockRemoved || res.reapDir == "" || res.reapEntry == "" || res.reapDirInfo == nil {
			t.Fatalf("expected removed+lockRemoved with retained wrapper identity, got %+v", res)
		}
		if _, statErr := os.Lstat(stageDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected stageDir removed, statErr=%v", statErr)
		}
		if _, statErr := os.Lstat(res.reapDir); statErr != nil {
			t.Fatalf("expected quarantine wrapper still present before retry, statErr=%v", statErr)
		}

		// Wrapper-only retry removes the retained quarantine wrapper.
		if err := removeQuarantineWrapperAndOwner(res.reapDir, res.reapDirInfo); err != nil {
			t.Fatalf("removeQuarantineWrapperAndOwner retry: %v", err)
		}
		if _, statErr := os.Lstat(res.reapDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected quarantine wrapper removed on retry, statErr=%v", statErr)
		}
	})

	t.Run("existing_quarantine_removed_and_absent_branches_propagate_wrapper_error", func(t *testing.T) {
		origRmWrap := removeQuarantineWrapperOtherFunc
		wrapErr := errors.New("injected existing wrapper remove error")
		t.Cleanup(func() { removeQuarantineWrapperOtherFunc = origRmWrap })

		// Case 1: existing quarantine with stage still present, wrapper removal fails after stage removed.
		base := t.TempDir()
		reapDir := filepath.Join(base, ".treedb-reap-existing-removed")
		stagePath := filepath.Join(reapDir, "stage")
		if err := os.MkdirAll(stagePath, 0o700); err != nil {
			t.Fatal(err)
		}
		reapInfo, err := os.Lstat(reapDir)
		if err != nil {
			t.Fatal(err)
		}
		stageInfo, err := os.Lstat(stagePath)
		if err != nil {
			t.Fatal(err)
		}

		removeQuarantineWrapperOtherFunc = func(string, os.FileInfo) error { return wrapErr }
		res, err := removeStageDirContentsThenDirState(filepath.Join(base, "orig"), stageInfo, "", reapDir, "stage", reapInfo, nil)
		if !errors.Is(err, wrapErr) {
			t.Fatalf("expected wrapErr on existing-quarantine removal, got %v", err)
		}
		if !res.removed || !res.lockRemoved || res.reapDir != reapDir || res.reapEntry != "stage" || res.reapDirInfo == nil {
			t.Fatalf("expected retained wrapper state after existing-quarantine removal, got %+v", res)
		}

		// Case 2: existing quarantine where quarantined stage is already absent -> absent:true + retained wrapper state.
		resAbsent, err := removeStageDirContentsThenDirState(filepath.Join(base, "orig"), stageInfo, "", reapDir, "stage", reapInfo, nil)
		if !errors.Is(err, wrapErr) {
			t.Fatalf("expected wrapErr on existing-quarantine absent branch, got %v", err)
		}
		if !resAbsent.absent || !resAbsent.lockRemoved || resAbsent.reapDir != reapDir || resAbsent.reapEntry != "stage" || resAbsent.reapDirInfo == nil {
			t.Fatalf("expected absent+lockRemoved with retained wrapper state, got %+v", resAbsent)
		}

		// Clearing fault lets wrapper-only retry finish removal.
		removeQuarantineWrapperOtherFunc = origRmWrap
		if err := removeQuarantineWrapperAndOwner(resAbsent.reapDir, resAbsent.reapDirInfo); err != nil {
			t.Fatalf("removeQuarantineWrapperAndOwner retry: %v", err)
		}
		if _, statErr := os.Lstat(reapDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected quarantine wrapper removed on retry, statErr=%v", statErr)
		}
	})

	t.Run("rename_and_wrapper_failure_retains_orphan_wrapper_and_stage_for_retry", func(t *testing.T) {
		requireSnapshotStagingSupported(t)
		base := t.TempDir()
		dbDir := filepath.Join(base, "db")
		d := openStagingTestDB(t, dbDir)
		defer func() { _ = d.Close() }()

		var cleanupErrs []error
		staged, cleanup, err := StageSnapshotDir(context.Background(), dbDir, StageDirOptions{
			StagingRoot: filepath.Join(base, "stage-root"),
			LiveDB:      d,
			OnCleanupError: func(e error) {
				cleanupErrs = append(cleanupErrs, e)
			},
		})
		if err != nil {
			t.Fatalf("StageSnapshotDir: %v", err)
		}

		origRename := renameStageOtherFunc
		origRmWrap := removeQuarantineWrapperOtherFunc
		t.Cleanup(func() {
			renameStageOtherFunc = origRename
			removeQuarantineWrapperOtherFunc = origRmWrap
		})

		renameErr := errors.New("injected rename failure")
		wrapErr := errors.New("injected orphan wrapper removal failure")
		failRename := true
		failWrap := true
		var orphanDir string

		renameStageOtherFunc = func(oldpath, newpath string) error {
			if failRename {
				failRename = false
				return renameErr
			}
			return origRename(oldpath, newpath)
		}
		removeQuarantineWrapperOtherFunc = func(reapDir string, expectedInfo os.FileInfo) error {
			if failWrap {
				failWrap = false
				orphanDir = reapDir
				return wrapErr
			}
			return origRmWrap(reapDir, expectedInfo)
		}

		// First cleanup fails rename and wrapper removal: stage remains pending
		// and orphaned wrapper is retained separately.
		cleanup()
		if len(cleanupErrs) != 1 || !errors.Is(cleanupErrs[0], renameErr) || !errors.Is(cleanupErrs[0], wrapErr) {
			t.Fatalf("expected joined rename+wrapper errors on first cleanup, got %v", cleanupErrs)
		}
		if orphanDir == "" {
			t.Fatal("expected orphan wrapper path to be captured")
		}
		if _, statErr := os.Lstat(staged); statErr != nil {
			t.Fatalf("expected stage dir %q still present before retry, statErr=%v", staged, statErr)
		}
		if _, statErr := os.Lstat(orphanDir); statErr != nil {
			t.Fatalf("expected orphan wrapper %q still present before retry, statErr=%v", orphanDir, statErr)
		}

		// Retry removes BOTH the pending stage dir and the orphaned wrapper.
		cleanup()
		if len(cleanupErrs) != 1 {
			t.Fatalf("expected retry cleanup to succeed cleanly, got %v", cleanupErrs)
		}
		if _, statErr := os.Lstat(staged); !os.IsNotExist(statErr) {
			t.Fatalf("expected stage dir %q removed on retry, statErr=%v", staged, statErr)
		}
		if _, statErr := os.Lstat(orphanDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected orphan wrapper %q removed on retry, statErr=%v", orphanDir, statErr)
		}
	})
}
