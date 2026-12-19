//go:build windows
// +build windows

package pager

import (
	"unsafe"

	"golang.org/x/sys/windows"

	"treedb.dev/internal/stableio"
)

func mmapFile(fd uintptr, offset int64, length int, _ bool) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if granularity := stableio.MmapOffsetGranularity(); granularity != 0 && offset%granularity != 0 {
		return nil, windows.ERROR_MAPPED_ALIGNMENT
	}
	size := offset + int64(length)
	h, err := windows.CreateFileMapping(windows.Handle(fd), nil, windows.PAGE_READWRITE, uint32(size>>32), uint32(size), nil)
	if err != nil {
		return nil, err
	}
	defer windows.CloseHandle(h)

	addr, err := windows.MapViewOfFile(h, windows.FILE_MAP_WRITE, uint32(offset>>32), uint32(offset), uintptr(length))
	if err != nil {
		return nil, err
	}
	if addr == 0 {
		return nil, windows.ERROR_INVALID_ADDRESS
	}
	return stableio.MappedFileViewBytes(addr, length), nil
}

func mmapFileReadOnly(fd uintptr, offset int64, length int, _ bool) ([]byte, error) {
	return stableio.MapFileReadOnly(fd, offset, length)
}

func mmapAvailable() error {
	return nil
}

func munmapFile(b []byte) error { return stableio.UnmapFileView(b) }

func msyncFile(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return windows.FlushViewOfFile(uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)))
}
