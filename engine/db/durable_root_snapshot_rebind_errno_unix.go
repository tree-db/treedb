//go:build unix

package db

import (
	"errors"
	"syscall"
)

func isSnapshotRebindHardlinkUnsupported(err error) bool {
	if errors.Is(err, errors.ErrUnsupported) {
		return true
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case syscall.EOPNOTSUPP, syscall.ENOSYS, syscall.EPERM, syscall.EXDEV, syscall.EMLINK:
			return true
		}
	}
	return false
}
