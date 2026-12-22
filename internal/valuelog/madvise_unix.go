//go:build !windows && !js && !wasip1

package valuelog

import (
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// madviseReleaseFilePages advises the kernel to release clean file-backed page
// cache mappings from this process's page tables while preserving the virtual
// address range for any concurrent lock-free readers. File-backed MAP_SHARED
// MADV_DONTNEED is safe with racing zero-copy readers because the kernel
// cleanly re-faults pages from the page cache on demand.
func madviseReleaseFilePages(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	pageSize := os.Getpagesize()
	if pageSize <= 0 {
		return false
	}
	addr := uintptr(unsafe.Pointer(unsafe.SliceData(data)))
	ps := uintptr(pageSize)
	if rem := addr % ps; rem != 0 {
		skip := int(ps - rem)
		if skip >= len(data) {
			return false
		}
		data = data[skip:]
	}
	n := len(data)
	if rem := n % pageSize; rem != 0 {
		up := n + (pageSize - rem)
		if up <= cap(data) {
			data = data[:up]
		} else {
			n -= rem
			if n <= 0 {
				return false
			}
			data = data[:n]
		}
	}
	_ = unix.Madvise(data, unix.MADV_DONTNEED)
	return true
}
