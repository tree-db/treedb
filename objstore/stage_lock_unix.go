//go:build unix && !aix && !solaris

package objstore

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

const (
	stageDirLockSupported   = true
	stagingRootLockFileName = ".treedb-objstore-staging.root.lock"
	stageOwnerMarker        = "treedb-objstore-stage-v1\n"
)

func flockRetryEINTR(fd int, how int) error {
	for {
		err := syscall.Flock(fd, how)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

func isHardlinkFallbackErr(err error) bool {
	return errors.Is(err, syscall.EXDEV) || errors.Is(err, syscall.EMLINK)
}

// acquireStagingRootLock acquires a shared (for snapshot staging) or
// non-blocking exclusive (for stale-directory sweeping) flock on
// <root>/.treedb-objstore-staging.root.lock. Shared locks let concurrent
// captures run in parallel while serializing MkdirTemp+LOCK creation against
// sweepers.
func acquireStagingRootLock(root string, exclusive bool) (release func(), acquired bool, err error) {
	if root == "" {
		return func() {}, true, nil
	}
	lockPath := filepath.Join(root, stagingRootLockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, false, err
	}
	how := syscall.LOCK_SH
	if exclusive {
		how = syscall.LOCK_EX | syscall.LOCK_NB
	}
	if err := flockRetryEINTR(int(f.Fd()), how); err != nil {
		_ = f.Close()
		if exclusive && (errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, true, nil
}

func acquireStageDirLock(dir string) (func(), error) {
	lockPath := filepath.Join(dir, snapshotStageLockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Truncate(0); err != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		return nil, err
	}
	if _, err := f.WriteString(stageOwnerMarker); err != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
		return nil, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, nil
}

// tryLockExistingStageDirForSweep attempts a non-blocking exclusive flock on an
// existing <dir>/LOCK without creating it, and verifies the file content
// matches stageOwnerMarker exactly. Callers MUST keep release open until
// os.RemoveAll(dir) finishes so no concurrent owner can race mid-removal.
func tryLockExistingStageDirForSweep(dir string) (release func(), locked bool, err error) {
	lockPath := filepath.Join(dir, snapshotStageLockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	unlockAndClose := func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, nil
		}
		return nil, false, err
	}
	fdInfo, fdErr := f.Stat()
	pathInfo, pathErr := os.Lstat(lockPath)
	if fdErr != nil || pathErr != nil || !fdInfo.Mode().IsRegular() || !pathInfo.Mode().IsRegular() || !os.SameFile(fdInfo, pathInfo) {
		unlockAndClose()
		if fdErr != nil {
			return nil, false, fdErr
		}
		if pathErr != nil {
			if errors.Is(pathErr, os.ErrNotExist) {
				return nil, false, nil
			}
			return nil, false, pathErr
		}
		return nil, false, errors.New("objstore: stage lock file changed during open")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		unlockAndClose()
		return nil, false, err
	}
	buf, err := io.ReadAll(io.LimitReader(f, int64(len(stageOwnerMarker))+1))
	if err != nil {
		unlockAndClose()
		return nil, false, err
	}
	if string(buf) != stageOwnerMarker {
		unlockAndClose()
		return nil, false, nil
	}
	var once sync.Once
	return func() {
		once.Do(unlockAndClose)
	}, true, nil
}
