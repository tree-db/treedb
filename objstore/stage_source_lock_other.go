//go:build !unix || aix || solaris

package objstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"treedb.dev/internal/lockfile"
)

func acquireSharedSourceLockInRoot(srcRoot *os.Root, resolvedDir string, srcDirInfo os.FileInfo, lockName string) (release func(), locked bool, missing bool, err error) {
	if srcRoot == nil {
		return nil, false, false, errors.New("objstore: nil source root handle")
	}
	if err := verifySourceDirIdentity(resolvedDir, srcDirInfo); err != nil {
		return nil, false, false, err
	}
	// openOptionalRegularFileInRoot uses kernel O_NOFOLLOW|O_NONBLOCK on Unix
	// (AIX/Solaris) and Lstat+Open+SameFile on non-Unix (Windows/WASM).
	inspectFile, exists, openErr := openOptionalRegularFileInRoot(srcRoot, lockName)
	if openErr != nil {
		return nil, false, false, openErr
	}
	if !exists {
		return nil, false, true, nil
	}
	defer inspectFile.Close()
	inspectInfo, inspectStatErr := inspectFile.Stat()
	if inspectStatErr != nil {
		return nil, false, false, inspectStatErr
	}
	if !inspectInfo.Mode().IsRegular() {
		return nil, false, false, fmt.Errorf("objstore: source lock %q is not a regular file", lockName)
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
