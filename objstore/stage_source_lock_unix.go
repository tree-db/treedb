//go:build unix && !aix && !solaris

package objstore

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

func flockRetryEINTR(fd int, how int) error {
	for {
		err := syscall.Flock(fd, how)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// acquireSharedSourceLockInRoot acquires a non-blocking shared flock on
// lockName strictly inside srcRoot (using kernel openat+O_NOFOLLOW+O_NONBLOCK)
// so a concurrent replacement of resolvedDir cannot redirect the source lock
// and a replacement FIFO never blocks.
// Returns (release, true, false, nil) when LOCK_SH was acquired,
// (nil, false, true, nil) when lockName does not exist, and
// (nil, false, false, nil) when LOCK_EX is held by a live writer.
func acquireSharedSourceLockInRoot(srcRoot *os.Root, _ string, _ os.FileInfo, lockName string) (release func(), locked bool, missing bool, err error) {
	if srcRoot == nil {
		return nil, false, false, errors.New("objstore: nil source root handle")
	}
	f, err := openFileInRootNoFollow(srcRoot, lockName, unix.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			return nil, false, true, nil
		}
		return nil, false, false, err
	}
	fi, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		return nil, false, false, statErr
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, false, false, fmt.Errorf("objstore: source lock %q is not a regular file", lockName)
	}
	if err := flockRetryEINTR(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, false, false, nil
		}
		return nil, false, false, err
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			_ = f.Close()
		})
	}, true, false, nil
}
