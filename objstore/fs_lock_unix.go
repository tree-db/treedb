//go:build unix && !aix && !solaris

package objstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
)

const fsSupportsCrossProcessCAS = true

func isNotDirError(err error) bool {
	return errors.Is(err, syscall.ENOTDIR)
}

// openRegularNoBlock opens full without blocking on POSIX FIFOs or special
// device nodes, verifies it is a regular file via f.Stat(), and returns
// errFSNonRegular if it is a directory, FIFO, socket, or device.
func openRegularNoBlock(full string) (*os.File, os.FileInfo, error) {
	f, err := os.OpenFile(full, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		if errors.Is(err, syscall.ENXIO) || errors.Is(err, syscall.EOPNOTSUPP) {
			return nil, nil, errFSNonRegular
		}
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

func replaceFSObject(from, to string) error { return os.Rename(from, to) }

// acquireFSProcessLock acquires an advisory exclusive OS kernel lock directly
// on the canonical FSBackend root directory descriptor via flock(2). Locking
// the root directory inode itself creates zero files inside FSBackend.Root or
// /tmp, avoids TMPDIR split-brain across processes, and is automatically
// released by the kernel on close or process exit/crash.
func acquireFSProcessLock(ctx context.Context, canonRoot string) (func(), error) {
	if err := os.MkdirAll(canonRoot, 0o755); err != nil {
		return nil, fmt.Errorf("objstore: create FSBackend root %q: %w", canonRoot, err)
	}
	dir, err := os.Open(canonRoot)
	if err != nil {
		return nil, fmt.Errorf("objstore: open FSBackend root %q for flock: %w", canonRoot, err)
	}

	backoff := time.Millisecond
	for {
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				_ = dir.Close()
				return nil, cerr
			}
		}
		err = syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				_ = syscall.Flock(int(dir.Fd()), syscall.LOCK_UN)
				_ = dir.Close()
			}, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) {
			_ = dir.Close()
			return nil, fmt.Errorf("objstore: flock %q: %w", canonRoot, err)
		}
		if ctx == nil {
			time.Sleep(backoff)
		} else {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				_ = dir.Close()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
		if backoff < 10*time.Millisecond {
			backoff *= 2
		}
	}
}
