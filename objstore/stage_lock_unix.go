//go:build unix && !aix && !solaris

package objstore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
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

// acquireStagingRootLock acquires a shared (for snapshot staging) or
// non-blocking exclusive (for stale-directory sweeping) flock on
// <root>/.treedb-objstore-staging.root.lock. Shared locks let concurrent
// captures run in parallel while serializing MkdirTemp+LOCK creation against
// sweepers. Shared waits poll with LOCK_SH|LOCK_NB and honor ctx cancellation;
// exclusive acquisitions are always non-blocking.
func acquireStagingRootLock(ctx context.Context, root string, exclusive bool) (release func(), acquired bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if root == "" {
		return func() {}, true, nil
	}
	lockPath := filepath.Join(root, stagingRootLockFileName)
	f, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, false, err
	}
	if exclusive {
		if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			_ = f.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
				return nil, false, nil
			}
			return nil, false, err
		}
	} else {
		backoff := time.Millisecond
		for {
			if err := ctx.Err(); err != nil {
				_ = f.Close()
				return nil, false, err
			}
			err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
			if err == nil {
				break
			}
			if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
				_ = f.Close()
				return nil, false, err
			}
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				_ = f.Close()
				return nil, false, ctx.Err()
			case <-timer.C:
			}
			if backoff < 10*time.Millisecond {
				backoff *= 2
			}
		}
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, true, nil
}

func stageOwnerLockPath(dir string) string {
	return dir + ".lock"
}

func acquireStageDirLock(dir string) (func(), error) {
	lockPath := stageOwnerLockPath(dir)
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
// existing sibling <dir>.lock without creating it, and verifies the file
// content matches stageOwnerMarker exactly. Keeping the owner lock outside
// stageDir keeps staged snapshots pure for engine/readonly opens. Callers MUST
// keep release open until payload, directory, and lock-file removal finish so
// no concurrent owner can race mid-removal.
func tryLockExistingStageDirForSweep(dir string) (release func(), locked bool, err error) {
	lockPath := stageOwnerLockPath(dir)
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
