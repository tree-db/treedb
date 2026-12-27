//go:build linux

package commitlog

import (
	"os"

	"golang.org/x/sys/unix"
	"treedb.dev/internal/durabilitycut"
)

// preallocateFixedWAL reserves physical disk blocks for [0, capacity) without
// writing zeros through the page cache. Returns supported=false when the
// filesystem or kernel does not support fallocate mode 0.
func preallocateFixedWAL(file *os.File, capacity int64) (bool, error) {
	if file == nil || capacity <= 0 {
		return false, nil
	}
	for {
		err := unix.Fallocate(int(file.Fd()), 0, 0, capacity)
		if err == unix.EINTR {
			continue
		}
		if err == nil {
			return true, nil
		}
		if err == unix.EOPNOTSUPP || err == unix.ENOSYS || err == unix.EINVAL {
			return false, nil
		}
		return false, err
	}
}

// Linux 5.14+ MADV_POPULATE_WRITE faults and maps writable page-cache folios
// in the background ahead worker so foreground MAP_SHARED direct-mmap appends
// avoid thousands of ext4_page_mkwrite faults. Best-effort: older kernels or
// unsupported mappings ignore EINVAL cleanly.
const (
	fixedWALMadvPopulateWrite = 23
	fixedWALPrefaultChunk     = 4 << 20
)

func prefaultFixedWALCancelable(file *os.File, capacity int64, cancelled func() bool) {
	if file == nil || capacity <= 0 || durabilitycut.Enabled() || !fixedWALWritableMmapArchSupported() {
		return
	}
	if uint64(capacity) > uint64(^uint(0)>>1) {
		return
	}
	mapped, err := unix.Mmap(int(file.Fd()), 0, int(capacity), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_SHARED)
	if err != nil {
		return
	}
	defer func() { _ = unix.Munmap(mapped) }()
	for off := 0; off < len(mapped); off += fixedWALPrefaultChunk {
		if cancelled != nil && cancelled() {
			return
		}
		end := min(off+fixedWALPrefaultChunk, len(mapped))
		if err := unix.Madvise(mapped[off:end], fixedWALMadvPopulateWrite); err != nil {
			return
		}
	}
}
