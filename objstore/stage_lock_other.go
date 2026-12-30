//go:build !linux && !darwin

package objstore

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/internal/lockfile"
)

const (
	stageDirLockSupported    = false
	stagingRootLockFileName  = ".treedb-objstore-staging.root.lock"
	stageOwnerMarkerPrefix   = "treedb-objstore-stage-v1\n"
	stageNonceFileName       = ".treedb-stage-nonce"
	stageNonceBytes          = 16
	stageNonceHexLen         = stageNonceBytes * 2
	maxStageOwnerRecordBytes = 4096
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

func acquireStagingRootLockInRoot(ctx context.Context, _ *os.Root, _ bool) (func(), bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	return func() {}, true, nil
}

func tryAcquireStagingRootLockShared(string) (func(), bool, error) {
	return func() {}, true, nil
}

func checkStagingRootReadableForCleanup(string) error {
	return nil
}

func checkStagingRootReadableForCleanupInRoot(*os.Root, string) error {
	return nil
}

func removeStageOwnerLockInRoot(stagingRoot *os.Root, lockBase string, expectedInfo os.FileInfo) error {
	if stagingRoot == nil {
		return nil
	}
	if lockBase == "" || lockBase == "." || lockBase == ".." || strings.ContainsAny(lockBase, "/\\") {
		return fmt.Errorf("objstore: refusing to unlink invalid stage lock name %q", lockBase)
	}
	curInfo, err := stagingRoot.Lstat(lockBase)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !curInfo.Mode().IsRegular() {
		return nil
	}
	if expectedInfo != nil && !sameFileFunc(curInfo, expectedInfo) {
		return nil
	}
	if err := stagingRoot.Remove(lockBase); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func removeStageOwnerLockBound(lockPath string, expectedInfo os.FileInfo) error {
	curInfo, err := os.Lstat(lockPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !curInfo.Mode().IsRegular() {
		return nil
	}
	if expectedInfo != nil && !os.SameFile(curInfo, expectedInfo) {
		return nil
	}
	if err := os.Remove(lockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func acquireSharedSourceLockInRoot(srcRoot *os.Root, resolvedDir string, srcDirInfo os.FileInfo, lockName string) (release func(), locked bool, missing bool, err error) {
	if srcRoot == nil {
		return nil, false, false, errors.New("objstore: nil source root handle")
	}
	if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
		return nil, false, false, err
	}
	linfo, statErr := srcRoot.Lstat(lockName)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return nil, false, true, nil
		}
		return nil, false, false, statErr
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, false, fmt.Errorf("objstore: source lock %q is not a regular file", lockName)
	}
	inspectFile, openErr := srcRoot.Open(lockName)
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) {
			return nil, false, true, nil
		}
		return nil, false, false, openErr
	}
	defer inspectFile.Close()
	inspectInfo, inspectStatErr := inspectFile.Stat()
	if inspectStatErr != nil {
		return nil, false, false, inspectStatErr
	}
	if !inspectInfo.Mode().IsRegular() || !os.SameFile(linfo, inspectInfo) {
		return nil, false, false, fmt.Errorf("%w: source lock %q changed during open", errSnapshotSourceChanged, lockName)
	}
	lf, lockErr := lockfile.AcquireShared(filepath.Join(resolvedDir, lockName))
	if lockErr != nil {
		if errors.Is(lockErr, lockfile.ErrLocked) {
			return nil, false, false, nil
		}
		if errors.Is(lockErr, os.ErrNotExist) {
			return nil, false, true, nil
		}
		return nil, false, false, lockErr
	}
	same, sameErr := lf.SameFile(inspectFile)
	if sameErr != nil {
		_ = lf.Close()
		return nil, false, false, fmt.Errorf("objstore: verify source lock %q identity: %w", lockName, sameErr)
	}
	if !same {
		_ = lf.Close()
		return nil, false, false, fmt.Errorf("%w: source lock %q changed during acquisition", errSnapshotSourceChanged, lockName)
	}
	curInfo, curErr := srcRoot.Lstat(lockName)
	if curErr != nil {
		_ = lf.Close()
		if errors.Is(curErr, os.ErrNotExist) {
			return nil, false, false, fmt.Errorf("%w: source lock %q disappeared during acquisition", errSnapshotSourceChanged, lockName)
		}
		return nil, false, false, curErr
	}
	if !curInfo.Mode().IsRegular() || !os.SameFile(inspectInfo, curInfo) {
		_ = lf.Close()
		return nil, false, false, fmt.Errorf("%w: source lock %q changed during acquisition", errSnapshotSourceChanged, lockName)
	}
	if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
		_ = lf.Close()
		return nil, false, false, err
	}
	return func() { _ = lf.Close() }, true, false, nil
}

func openSourceRegularInRootNoFollow(srcRoot *os.Root, relSlash string) (*os.File, os.FileInfo, error) {
	if srcRoot == nil {
		return nil, nil, errors.New("objstore: nil source root handle")
	}
	if relSlash == "" || relSlash[0] == '/' || strings.Contains(relSlash, "\\") {
		return nil, nil, fmt.Errorf("objstore: invalid snapshot relative path %q", relSlash)
	}
	relOS := filepath.FromSlash(relSlash)
	linfo, err := srcRoot.Lstat(relOS)
	if err != nil {
		return nil, nil, err
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return nil, nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
	}
	if !linfo.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("objstore: snapshot source %q is not a regular file", relSlash)
	}
	f, err := srcRoot.Open(relOS)
	if err != nil {
		return nil, nil, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: snapshot source %q changed during open", errSnapshotSourceChanged, relSlash)
	}
	return f, finfo, nil
}

func openSourceRegularNoFollow(srcRoot, relSlash string) (*os.File, os.FileInfo, error) {
	root, err := os.OpenRoot(srcRoot)
	if err != nil {
		return nil, nil, err
	}
	defer root.Close()
	return openSourceRegularInRootNoFollow(root, relSlash)
}

func openOptionalRegularFileInRoot(root *os.Root, name string) (*os.File, bool, error) {
	if root == nil {
		return nil, false, errors.New("objstore: nil root handle")
	}
	linfo, err := root.Lstat(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", name)
	}
	f, err := root.Open(name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q changed during read", name)
	}
	return f, true, nil
}

func openOptionalRegularFile(path string) (*os.File, bool, error) {
	linfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !linfo.Mode().IsRegular() {
		return nil, false, fmt.Errorf("objstore: %q is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		_ = f.Close()
		return nil, false, fmt.Errorf("objstore: %q changed during read", path)
	}
	return f, true, nil
}

func readOptionalRegularFile(path string, maxBytes int64) ([]byte, bool, error) {
	f, exists, err := openOptionalRegularFile(path)
	if err != nil || !exists {
		return nil, exists, err
	}
	defer f.Close()
	if maxBytes > 0 {
		if info, statErr := f.Stat(); statErr == nil && info.Size() > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
		if err != nil {
			return nil, false, err
		}
		if int64(len(data)) > maxBytes {
			return nil, false, fmt.Errorf("objstore: %q exceeds maximum size %d bytes", path, maxBytes)
		}
		return data, true, nil
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, err
	}
	return data, true, nil
}

func stageOwnerLockPath(dir string) string {
	return dir + ".lock"
}

func acquireStageDirLock(string) (string, os.FileInfo, func(), error) {
	return "", nil, func() {}, nil
}

func acquireStageDirLockWithInfo(dir string) (string, os.FileInfo, os.FileInfo, func(), error) {
	candRoot, err := os.OpenRoot(dir)
	if err != nil {
		return "", nil, nil, nil, err
	}
	defer candRoot.Close()
	return acquireStageDirLockInRoot(nil, filepath.Base(filepath.Clean(dir)), candRoot)
}

func acquireStageDirLockInRoot(_ *os.Root, _ string, candRoot *os.Root) (string, os.FileInfo, os.FileInfo, func(), error) {
	if candRoot == nil {
		return "", nil, nil, nil, errors.New("objstore: nil stage directory root")
	}
	dirInfo, err := candRoot.Stat(".")
	if err != nil {
		return "", nil, nil, nil, err
	}
	return "", dirInfo, nil, func() {}, nil
}

func tryLockExistingStageDirForSweep(string, os.FileInfo) (string, os.FileInfo, func(), bool, error) {
	return "", nil, nil, false, errStageDirLockUnsupported
}

func tryLockExistingStageDirForSweepInRoot(*os.Root, string, os.FileInfo) (string, os.FileInfo, func(), bool, error) {
	return "", nil, nil, false, errStageDirLockUnsupported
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

type stageCleanupResult struct {
	removed     bool
	absent      bool
	lockRemoved bool
	reapDir     string
	reapEntry   string
	reapDirInfo os.FileInfo
}

func sameQuarantineWrapper(reapDir string, expectedReapInfo os.FileInfo) bool {
	if reapDir == "" {
		return false
	}
	if expectedReapInfo == nil {
		return true
	}
	curInfo, err := os.Lstat(reapDir)
	if err != nil {
		return false
	}
	return curInfo.IsDir() && os.SameFile(curInfo, expectedReapInfo)
}

func removeQuarantineWrapperAndOwner(reapDir string, expectedReapInfo os.FileInfo) error {
	if reapDir == "" {
		return nil
	}
	if expectedReapInfo != nil {
		curInfo, err := os.Lstat(reapDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if !curInfo.IsDir() || !os.SameFile(curInfo, expectedReapInfo) {
			return nil
		}
	}
	if err := os.Remove(reapDir); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func sweepQuarantineDirUnix(string, string) (bool, error) {
	return false, nil
}

func sweepQuarantineDirInRootUnix(*os.Root, string, string) (bool, error) {
	return false, nil
}

func removeStageDirContentsThenDir(stageDir string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (bool, error) {
	res, err := removeStageDirContentsThenDirState(stageDir, expectedInfo, expectedNonce, "", "", nil, removeOwnerLock)
	return res.removed, err
}

func removeStageDirContentsThenDirStateInRoot(_ *os.Root, stageDir, _ string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (stageCleanupResult, error) {
	return removeStageDirContentsThenDirState(stageDir, expectedInfo, expectedNonce, "", "", nil, removeOwnerLock)
}

func removeStageDirContentsThenDirInRoot(_ *os.Root, stageDir, _ string, expectedInfo os.FileInfo, expectedNonce string, removeOwnerLock func() error) (bool, error) {
	return removeStageDirContentsThenDir(stageDir, expectedInfo, expectedNonce, removeOwnerLock)
}

func publishPendingStageDirInRoot(*os.Root, string, string, os.FileInfo) (bool, error) {
	return false, errors.ErrUnsupported
}

func removePendingStageDirInRoot(*os.Root, string, string, os.FileInfo) (bool, string, error) {
	return false, "", nil
}

func removePendingStageDirViaQuarantineInRoot(*os.Root, string, string, string, os.FileInfo, string, os.FileInfo) (bool, string, error) {
	return false, "", nil
}

func readQuarantineStageBaseInRootUnix(*os.Root, string) (string, bool, error) {
	return "", false, nil
}

func sweepOrphanedStageOwnerLockInRootUnix(*os.Root, string, string) (bool, error) {
	return false, nil
}

func removeStageDirContentsThenDirState(stageDir string, expectedInfo os.FileInfo, expectedNonce, existingReapDir, existingReapEntry string, existingReapDirInfo os.FileInfo, removeOwnerLock func() error) (stageCleanupResult, error) {
	targetDir := stageDir
	reapDir := existingReapDir
	reapEntry := existingReapEntry
	reapDirInfo := existingReapDirInfo
	if existingReapDir != "" && existingReapEntry != "" {
		reapInfo, err := os.Lstat(existingReapDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return stageCleanupResult{absent: true}, nil
			}
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
		}
		if !reapInfo.IsDir() || (reapDirInfo != nil && !os.SameFile(reapInfo, reapDirInfo)) {
			// Quarantine wrapper was replaced with a different directory; preserve
			// the replacement wrapper and the owner lock.
			return stageCleanupResult{}, nil
		}
		if reapDirInfo == nil {
			reapDirInfo = reapInfo
		}
		targetDir = filepath.Join(existingReapDir, existingReapEntry)
	}
	if linfo, err := os.Lstat(targetDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if existingReapDir != "" {
				if removeOwnerLock != nil {
					if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
						return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
					}
				}
				removeQuarantineWrapperAndOwner(existingReapDir, reapDirInfo)
				return stageCleanupResult{absent: true, lockRemoved: true}, nil
			}
			return stageCleanupResult{absent: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	} else if !linfo.IsDir() || (expectedInfo != nil && !os.SameFile(linfo, expectedInfo)) {
		return stageCleanupResult{}, nil
	}
	root, err := os.OpenRoot(targetDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if existingReapDir != "" {
				if removeOwnerLock != nil {
					if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
						return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
					}
				}
				removeQuarantineWrapperAndOwner(existingReapDir, reapDirInfo)
				return stageCleanupResult{absent: true, lockRemoved: true}, nil
			}
			return stageCleanupResult{absent: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	}
	defer root.Close()
	openedInfo, err := root.Stat(".")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return stageCleanupResult{absent: true}, nil
		}
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	}
	if expectedInfo != nil && !os.SameFile(openedInfo, expectedInfo) {
		return stageCleanupResult{}, nil
	}
	nonceStatus, err := verifyStageDirNonceRoot(root, expectedNonce)
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	}
	if nonceStatus != stageNonceMatch {
		return stageCleanupResult{}, nil
	}
	dirFile, err := root.Open(".")
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	}
	for _, entry := range entries {
		if err := root.RemoveAll(entry.Name()); err != nil {
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
		}
	}
	_ = root.Close()
	if existingReapDir != "" && existingReapEntry != "" {
		if curInfo, statErr := os.Lstat(targetDir); statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				if removeOwnerLock != nil {
					if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
						return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
					}
				}
				removeQuarantineWrapperAndOwner(existingReapDir, reapDirInfo)
				return stageCleanupResult{lockRemoved: true}, nil
			}
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, statErr
		} else if !curInfo.IsDir() || !os.SameFile(curInfo, openedInfo) || (expectedInfo != nil && !os.SameFile(curInfo, expectedInfo)) {
			return stageCleanupResult{}, fmt.Errorf("objstore: quarantined stage directory %q changed before final removal", reapDir)
		}
		if err := os.Remove(targetDir); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if removeOwnerLock != nil {
					if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
						return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
					}
				}
				removeQuarantineWrapperAndOwner(existingReapDir, reapDirInfo)
				return stageCleanupResult{lockRemoved: true}, nil
			}
			return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
		}
		if removeOwnerLock != nil {
			if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
				return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
			}
		}
		removeQuarantineWrapperAndOwner(existingReapDir, reapDirInfo)
		return stageCleanupResult{removed: true, lockRemoved: true}, nil
	}
	if expectedInfo != nil {
		curInfo, statErr := os.Lstat(stageDir)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return stageCleanupResult{absent: true}, nil
			}
			return stageCleanupResult{}, statErr
		}
		if !curInfo.IsDir() || !os.SameFile(curInfo, expectedInfo) {
			return stageCleanupResult{}, nil
		}
	}
	parentPath := filepath.Dir(stageDir)
	reapDir, err = os.MkdirTemp(parentPath, ".treedb-reap-*")
	if err != nil {
		return stageCleanupResult{}, err
	}
	_ = os.Chmod(reapDir, 0o700)
	reapDirInfo, err = os.Lstat(reapDir)
	if err != nil {
		_ = os.Remove(reapDir)
		return stageCleanupResult{}, err
	}
	reapEntry = "stage"
	movedPath := filepath.Join(reapDir, reapEntry)
	if err := os.Rename(stageDir, movedPath); err != nil {
		removeQuarantineWrapperAndOwner(reapDir, reapDirInfo)
		if errors.Is(err, os.ErrNotExist) {
			return stageCleanupResult{absent: true}, nil
		}
		return stageCleanupResult{}, err
	}
	movedInfo, statErr := os.Lstat(movedPath)
	if statErr != nil {
		return stageCleanupResult{
			reapDir:     reapDir,
			reapEntry:   reapEntry,
			reapDirInfo: reapDirInfo,
		}, statErr
	}
	if !movedInfo.IsDir() || !os.SameFile(movedInfo, openedInfo) || (expectedInfo != nil && !os.SameFile(movedInfo, expectedInfo)) {
		// Leave the unrelated moved entry untouched inside quarantine; never
		// plain-rename back over a possible replacement at stageDir.
		return stageCleanupResult{
			reapDir:     reapDir,
			reapEntry:   reapEntry,
			reapDirInfo: reapDirInfo,
		}, fmt.Errorf("objstore: stage directory %q changed before final removal (quarantined at %q)", stageDir, movedPath)
	}
	if err := os.Remove(movedPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if removeOwnerLock != nil {
				if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
					return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
				}
			}
			removeQuarantineWrapperAndOwner(reapDir, reapDirInfo)
			return stageCleanupResult{lockRemoved: true}, nil
		}
		// Never plain-rename back over a possible replacement at stageDir;
		// retain the quarantine location so retryable cleanup() finishes it.
		return stageCleanupResult{reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, err
	}
	if removeOwnerLock != nil {
		if lockErr := removeOwnerLock(); lockErr != nil && !errors.Is(lockErr, os.ErrNotExist) {
			return stageCleanupResult{removed: true, lockRemoved: false, reapDir: reapDir, reapEntry: reapEntry, reapDirInfo: reapDirInfo}, lockErr
		}
	}
	removeQuarantineWrapperAndOwner(reapDir, reapDirInfo)
	return stageCleanupResult{removed: true, lockRemoved: true}, nil
}
