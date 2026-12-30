//go:build !unix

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
		case syscall.Errno(0x1), // ERROR_INVALID_FUNCTION
			syscall.Errno(0x11),  // ERROR_NOT_SAME_DEVICE
			syscall.Errno(0x32),  // ERROR_NOT_SUPPORTED
			syscall.Errno(0x476): // ERROR_TOO_MANY_LINKS
			return true
		}
	}
	return false
}
