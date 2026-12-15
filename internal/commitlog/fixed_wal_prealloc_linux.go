//go:build linux

package commitlog

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// preallocateFixedWALFile reserves physical blocks for capacity bytes via
// fallocate(0, 0, capacity) so relaxed TDBWAL4 containers avoid multi-MiB
// pwrite zero-fill stalls while guaranteeing backing storage against SIGBUS on
// MAP_SHARED writes. Returns (false, nil) on filesystems without fallocate
// support so callers fall back to zero-fill.
func preallocateFixedWALFile(file *os.File, capacity int64) (bool, error) {
	if file == nil || capacity <= 0 {
		return false, nil
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return false, err
	}
	var fErr error
	ctrlErr := rawConn.Control(func(fd uintptr) {
		for {
			fErr = unix.Fallocate(int(fd), 0, 0, capacity)
			if !errors.Is(fErr, unix.EINTR) {
				break
			}
		}
	})
	if ctrlErr != nil {
		return false, ctrlErr
	}
	if fErr != nil {
		if errors.Is(fErr, unix.EOPNOTSUPP) || errors.Is(fErr, unix.ENOSYS) || errors.Is(fErr, unix.EINVAL) {
			return false, nil
		}
		return false, fErr
	}
	return true, nil
}
