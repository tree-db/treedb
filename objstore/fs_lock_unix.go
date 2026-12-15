//go:build unix

package objstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
)

// openRegularNoBlock opens full without blocking on POSIX FIFOs or special
// device nodes, verifies it is a regular file via f.Stat(), and returns
// errFSNonRegular if it is a directory, FIFO, socket, or device.
func openRegularNoBlock(full string) (*os.File, os.FileInfo, error) {
	f, err := os.OpenFile(full, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, info, errFSNonRegular
	}
	return f, info, nil
}

// acquireFSProcessLock acquires an advisory exclusive OS kernel lock on an
// external temp-directory lockfile keyed by sha256(canonRoot) via flock(2).
// Storing the lockfile outside FSBackend.Root keeps the object namespace clean,
// and keeping the lockfile in place ensures all processes contend on the same
// inode while the kernel releases the lock automatically on close or crash.
func acquireFSProcessLock(ctx context.Context, canonRoot string) (func(), error) {
	lockPath := fsProcessLockPath(canonRoot)
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("objstore: open FSBackend lock %q: %w", lockPath, err)
	}

	backoff := time.Millisecond
	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				_ = f.Close()
				return nil, cerr
			}
		}
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
				_ = f.Close()
			}, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = f.Close()
			return nil, fmt.Errorf("objstore: flock %q: %w", lockPath, err)
		}
		if ctx == nil {
			time.Sleep(backoff)
		} else {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				_ = f.Close()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		if backoff < 10*time.Millisecond {
			backoff *= 2
		}
	}
}
