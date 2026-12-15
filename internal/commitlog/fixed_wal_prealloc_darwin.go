//go:build darwin

package commitlog

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

// preallocateFixedWALFile reserves physical blocks for capacity bytes on APFS
// via fcntl(F_PREALLOCATE) + ftruncate so relaxed TDBWAL4 containers avoid
// multi-MiB pwrite zero-fill stalls while still guaranteeing backing storage
// against SIGBUS on MAP_SHARED writes. Returns (false, nil) on filesystems
// that do not support F_PREALLOCATE so callers fall back to zero-fill.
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
		store := &unix.Fstore_t{
			Flags:   unix.F_ALLOCATECONTIG | unix.F_ALLOCATEALL,
			Posmode: unix.F_PEOFPOSMODE,
			Offset:  0,
			Length:  capacity,
		}
		fErr = unix.FcntlFstore(fd, unix.F_PREALLOCATE, store)
		if fErr != nil {
			store.Flags = unix.F_ALLOCATEALL
			fErr = unix.FcntlFstore(fd, unix.F_PREALLOCATE, store)
		}
	})
	if ctrlErr != nil {
		return false, ctrlErr
	}
	if fErr != nil {
		if errors.Is(fErr, unix.ENOTSUP) || errors.Is(fErr, unix.EOPNOTSUPP) || errors.Is(fErr, unix.EINVAL) || errors.Is(fErr, unix.ENODEV) {
			return false, nil
		}
		return false, fErr
	}
	if err := file.Truncate(capacity); err != nil {
		return false, err
	}
	return true, nil
}
