//go:build !unix || aix || solaris

package objstore

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	stageDirLockSupported   = false
	stagingRootLockFileName = ".treedb-objstore-staging.root.lock"
	stageOwnerMarkerPrefix  = "treedb-objstore-stage-v1\n"
	stageNonceFileName      = ".treedb-stage-nonce"
	stageNonceBytes         = 16
	stageNonceHexLen        = stageNonceBytes * 2
)

var errStageDirLockUnsupported = errors.New("objstore: stage directory flock is unsupported on this platform")

func formatStageOwnerMarker(os.FileInfo, string) (string, bool) {
	return "", false
}

func acquireStagingRootLock(ctx context.Context, _ string, _ bool) (func(), bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	return func() {}, true, nil
}

func checkStagingRootReadableForCleanup(string) error {
	return nil
}

func stageOwnerLockPath(dir string) string {
	return dir + ".lock"
}

func acquireStageDirLock(string) (string, func(), error) {
	return "", func() {}, nil
}

func tryLockExistingStageDirForSweep(string, os.FileInfo) (string, func(), bool, error) {
	return "", nil, false, errStageDirLockUnsupported
}

func clearDirContentsBound(dir string, expectedInfo os.FileInfo) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if expectedInfo != nil {
		openedInfo, err := root.Stat(".")
		if err != nil {
			return err
		}
		if !os.SameFile(openedInfo, expectedInfo) {
			return fmt.Errorf("objstore: snapshot stage directory %q changed during retry", dir)
		}
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if err := root.RemoveAll(entry.Name()); err != nil {
			return err
		}
	}
	return nil
}

func verifyStageDirNonceRoot(root *os.Root, expectedNonce string) (stageNonceStatus, error) {
	if expectedNonce == "" {
		return stageNonceMatch, nil
	}
	lstatInfo, err := root.Lstat(stageNonceFileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return stageNonceMissing, nil
		}
		return stageNonceMismatch, err
	}
	if !lstatInfo.Mode().IsRegular() {
		return stageNonceMismatch, nil
	}
	f, err := root.Open(stageNonceFileName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return stageNonceMissing, nil
		}
		return stageNonceMismatch, err
	}
	defer f.Close()
	fdInfo, err := f.Stat()
	if err != nil {
		return stageNonceMismatch, err
	}
	if !fdInfo.Mode().IsRegular() || !os.SameFile(lstatInfo, fdInfo) {
		return stageNonceMismatch, nil
	}
	want := []byte(expectedNonce + "\n")
	buf, err := io.ReadAll(io.LimitReader(f, int64(len(want))+1))
	if err != nil {
		return stageNonceMismatch, err
	}
	if subtle.ConstantTimeCompare(buf, want) == 1 {
		return stageNonceMatch, nil
	}
	return stageNonceMismatch, nil
}

func removeStageDirContentsThenDir(stageDir string, expectedInfo os.FileInfo, expectedNonce string) (bool, error) {
	if linfo, err := os.Lstat(stageDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	} else if !linfo.IsDir() || (expectedInfo != nil && !os.SameFile(linfo, expectedInfo)) {
		return false, nil
	}
	root, err := os.OpenRoot(stageDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer root.Close()
	openedInfo, err := root.Stat(".")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if expectedInfo != nil && !os.SameFile(openedInfo, expectedInfo) {
		return false, nil
	}
	nonceStatus, err := verifyStageDirNonceRoot(root, expectedNonce)
	if err != nil {
		return false, err
	}
	if nonceStatus != stageNonceMatch {
		return false, nil
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return false, err
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if err := root.RemoveAll(entry.Name()); err != nil {
			return false, err
		}
	}
	_ = root.Close()
	if expectedInfo != nil {
		curInfo, statErr := os.Lstat(stageDir)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return false, nil
			}
			return false, statErr
		}
		if !curInfo.IsDir() || !os.SameFile(curInfo, expectedInfo) {
			return false, nil
		}
	}
	parentPath := filepath.Dir(stageDir)
	reapDir, err := os.MkdirTemp(parentPath, ".treedb-reap-*")
	if err != nil {
		return false, err
	}
	_ = os.Chmod(reapDir, 0o700)
	movedPath := filepath.Join(reapDir, "stage")
	if err := os.Rename(stageDir, movedPath); err != nil {
		_ = os.Remove(reapDir)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	movedInfo, statErr := os.Lstat(movedPath)
	if statErr != nil {
		_ = os.Remove(reapDir)
		return false, statErr
	}
	if !movedInfo.IsDir() || !os.SameFile(movedInfo, openedInfo) || (expectedInfo != nil && !os.SameFile(movedInfo, expectedInfo)) {
		if _, dstErr := os.Lstat(stageDir); errors.Is(dstErr, os.ErrNotExist) {
			_ = os.Rename(movedPath, stageDir)
		}
		_ = os.Remove(reapDir)
		return false, fmt.Errorf("objstore: stage directory %q changed before final removal", stageDir)
	}
	if err := os.Remove(movedPath); err != nil {
		if _, dstErr := os.Lstat(stageDir); errors.Is(dstErr, os.ErrNotExist) {
			_ = os.Rename(movedPath, stageDir)
		}
		_ = os.Remove(reapDir)
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	_ = os.Remove(reapDir)
	return true, nil
}
