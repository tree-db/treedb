//go:build linux

package valuelog

import (
	"os"

	"golang.org/x/sys/unix"
)

// hintAsyncWritebackRange issues a strictly non-blocking Linux
// sync_file_range(SYNC_FILE_RANGE_WRITE) advisory hint on [offset, offset+nbytes)
// so the kernel begins flushing dirty page-cache extents to storage before a
// subsequent fdatasync/Sync barrier. It never sets WAIT_BEFORE or WAIT_AFTER
// and never replaces Sync.
func hintAsyncWritebackRange(f *os.File, offset, nbytes int64) error {
	if f == nil || offset < 0 || nbytes <= 0 {
		return nil
	}
	rawConn, err := f.SyscallConn()
	if err != nil {
		return nil
	}
	var sysErr error
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		for {
			err := unix.SyncFileRange(int(fd), offset, nbytes, unix.SYNC_FILE_RANGE_WRITE)
			if err == unix.EINTR {
				continue
			}
			sysErr = err
			return
		}
	}); ctrlErr != nil {
		return nil
	}
	switch sysErr {
	case nil, unix.ENOSYS, unix.EINVAL, unix.ESPIPE, unix.EOPNOTSUPP:
		return nil
	default:
		return sysErr
	}
}
