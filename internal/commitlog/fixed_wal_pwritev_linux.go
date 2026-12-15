//go:build linux

package commitlog

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

const (
	fixedWALSupportsPwritev       = true
	fixedWALSupportsPwritev2DSync = true
)

func writeFixedAtParts(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
	if file == nil {
		return 0, os.ErrInvalid
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return 0, err
	}
	parts := [3][]byte{header, frame, tail}
	remaining := parts[:]
	var syscalls uint64
	var opErr error
	ctrlErr := rawConn.Control(func(fd uintptr) {
		for len(remaining) > 0 {
			for len(remaining) > 0 && len(remaining[0]) == 0 {
				remaining = remaining[1:]
			}
			if len(remaining) == 0 {
				return
			}
			syscalls++
			n, werr := unix.Pwritev(int(fd), remaining, offset)
			if werr != nil {
				if werr == unix.EINTR || werr == unix.EAGAIN {
					continue
				}
				opErr = werr
				return
			}
			if n <= 0 {
				opErr = io.ErrShortWrite
				return
			}
			offset += int64(n)
			written := n
			for written > 0 && len(remaining) > 0 {
				if written >= len(remaining[0]) {
					written -= len(remaining[0])
					remaining = remaining[1:]
					continue
				}
				remaining[0] = remaining[0][written:]
				written = 0
			}
		}
	})
	if ctrlErr != nil {
		return syscalls, ctrlErr
	}
	return syscalls, opErr
}

// probeFixedWALPwritev2DSync tests whether the kernel and underlying filesystem
// accept pwritev2(..., RWF_DSYNC) on file using a non-empty, idempotent 1-byte
// write of the already-initialized header byte at offset 0. A non-empty write
// guarantees Linux VFS and the target filesystem validate RWF_DSYNC (whereas a
// zero-length pwritev2 can return early before checking RWF_DSYNC).
//
// Returns (true, nil) if supported, (false, nil) if cleanly unsupported
// (EOPNOTSUPP/EINVAL/ENOSYS), or (false, err) on any hard I/O error (e.g. EIO,
// ENOSPC, short write) so callers serialize and latch fail-stop instead of
// silently falling back.
func probeFixedWALPwritev2DSync(file *os.File) (bool, error) {
	if file == nil {
		return false, nil
	}
	var hdr [1]byte
	if n, err := file.ReadAt(hdr[:], 0); err != nil {
		return false, err
	} else if n != 1 {
		return false, io.ErrShortWrite
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return false, err
	}
	ivs := [1][]byte{hdr[:]}
	var (
		supported bool
		opErr     error
	)
	ctrlErr := rawConn.Control(func(fd uintptr) {
		for {
			n, werr := unix.Pwritev2(int(fd), ivs[:], 0, unix.RWF_DSYNC)
			if werr == unix.EINTR || werr == unix.EAGAIN {
				continue
			}
			if werr == nil {
				if n == 1 {
					supported = true
				} else {
					opErr = io.ErrShortWrite
				}
				return
			}
			if werr == unix.EOPNOTSUPP || werr == unix.EINVAL || werr == unix.ENOSYS {
				return
			}
			opErr = werr
			return
		}
	})
	if ctrlErr != nil {
		return false, ctrlErr
	}
	return supported, opErr
}

// pwritev2FixedAtPartsDSync fuses writing a fixed-WAL extent and syncing its
// data into a single Linux pwritev2(..., RWF_DSYNC) syscall. Callers must
// verify support first via probeFixedWALPwritev2DSync; any error returned from
// a real data write (including EOPNOTSUPP, EINVAL, ENOSYS, EIO, ENOSPC) is
// treated as a hard barrier failure so callers always latch fail-stop and fire
// OnFileSyncError rather than silently swallowing a sync-phase failure.
func pwritev2FixedAtPartsDSync(file *os.File, offset int64, header, frame, tail []byte) (uint64, error) {
	if file == nil {
		return 0, os.ErrInvalid
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return 0, err
	}
	parts := [3][]byte{header, frame, tail}
	remaining := parts[:]
	var syscalls uint64
	var opErr error
	ctrlErr := rawConn.Control(func(fd uintptr) {
		for len(remaining) > 0 {
			for len(remaining) > 0 && len(remaining[0]) == 0 {
				remaining = remaining[1:]
			}
			if len(remaining) == 0 {
				return
			}
			syscalls++
			n, werr := unix.Pwritev2(int(fd), remaining, offset, unix.RWF_DSYNC)
			if werr != nil {
				if werr == unix.EINTR || werr == unix.EAGAIN {
					continue
				}
				opErr = werr
				return
			}
			if n <= 0 {
				opErr = io.ErrShortWrite
				return
			}
			offset += int64(n)
			written := n
			for written > 0 && len(remaining) > 0 {
				if written >= len(remaining[0]) {
					written -= len(remaining[0])
					remaining = remaining[1:]
					continue
				}
				remaining[0] = remaining[0][written:]
				written = 0
			}
		}
	})
	if ctrlErr != nil {
		return syscalls, ctrlErr
	}
	return syscalls, opErr
}

// hintFixedWALWriteback asynchronously initiates writeback for a bounded
// fixed-WAL initialization chunk without blocking on per-chunk completion or
// issuing a journal-wide fsync barrier. Non-blocking SYNC_FILE_RANGE_WRITE
// drips dirty pages to storage steadily while avoiding synchronous writeback
// drains that contend with concurrent foreground fdatasyncs; the mandatory
// final fixedWALInitializeSync still guarantees full durability before
// publication.
func hintFixedWALWriteback(file *os.File, offset, length int64) {
	if file == nil || length <= 0 {
		return
	}
	rawConn, err := file.SyscallConn()
	if err != nil {
		return
	}
	const flags = unix.SYNC_FILE_RANGE_WRITE
	_ = rawConn.Control(func(fd uintptr) {
		_ = unix.SyncFileRange(int(fd), offset, length, flags)
	})
}
