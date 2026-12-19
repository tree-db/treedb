//go:build (!unix && !windows) || aix || solaris

package objstore

import (
	"context"
	"os"
)

const fsSupportsCrossProcessCAS = false

func isNotDirError(err error) bool {
	return false
}

func openRegularNoBlock(full string) (*os.File, os.FileInfo, error) {
	info, err := os.Stat(full)
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, info, errFSNonRegular
	}
	f, err := os.Open(full)
	if err != nil {
		return nil, nil, err
	}
	finfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !finfo.Mode().IsRegular() {
		_ = f.Close()
		return nil, finfo, errFSNonRegular
	}
	return f, finfo, nil
}

func replaceFSObject(from, to string) error { return os.Rename(from, to) }

// acquireFSProcessLock is an in-process-only no-op on targets without OS
// kernel flock(2) or Windows LockFileEx (avoiding orphaned lockfiles on crash).
// In-process cross-instance serialization is still enforced by
// acquireFSRootLock; cross-process FS CAS locking uses kernel locks on Unix
// (fs_lock_unix.go) and Windows (fs_lock_windows.go).
func acquireFSProcessLock(ctx context.Context, _ string) (func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return func() {}, nil
}
