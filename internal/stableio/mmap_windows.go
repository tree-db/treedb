package stableio

import (
	"errors"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	modkernel32       = windows.NewLazySystemDLL("kernel32.dll")
	procGetSystemInfo = modkernel32.NewProc("GetSystemInfo")
)

// systemInfo mirrors Windows SYSTEM_INFO for allocation granularity lookup.
type systemInfo struct {
	wProcessorArchitecture      uint16
	wReserved                   uint16
	dwPageSize                  uint32
	lpMinimumApplicationAddress uintptr
	lpMaximumApplicationAddress uintptr
	dwActiveProcessorMask       uintptr
	dwNumberOfProcessors        uint32
	dwProcessorType             uint32
	dwAllocationGranularity     uint32
	wProcessorLevel             uint16
	wProcessorRevision          uint16
}

var allocationGranularity = func() int64 {
	var info systemInfo
	_, _, _ = procGetSystemInfo.Call(uintptr(unsafe.Pointer(&info)))
	return int64(info.dwAllocationGranularity)
}()

// MmapOffsetGranularity returns the alignment required for file view offsets.
func MmapOffsetGranularity() int64 { return allocationGranularity }

// MapFileReadOnly maps an aligned file range. The caller owns the view and must unmap it.
func MapFileReadOnly(fd uintptr, offset int64, length int) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if allocationGranularity != 0 && offset%allocationGranularity != 0 {
		return nil, windows.ERROR_MAPPED_ALIGNMENT
	}
	size := offset + int64(length)
	h, err := windows.CreateFileMapping(windows.Handle(fd), nil, windows.PAGE_READONLY, uint32(size>>32), uint32(size), nil)
	if err != nil {
		return nil, err
	}

	addr, err := windows.MapViewOfFile(h, windows.FILE_MAP_READ, uint32(offset>>32), uint32(offset), uintptr(length))
	closeErr := windows.CloseHandle(h)
	if err != nil {
		if closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		return nil, err
	}
	if closeErr != nil {
		return nil, errors.Join(closeErr, windows.UnmapViewOfFile(addr))
	}
	if addr == 0 {
		return nil, windows.ERROR_INVALID_ADDRESS
	}
	return MappedFileViewBytes(addr, length), nil
}

// UnmapFileView releases the original file view.
func UnmapFileView(b []byte) error {
	if len(b) == 0 {
		return nil
	}
	return windows.UnmapViewOfFile(uintptr(unsafe.Pointer(&b[0])))
}

// MappedFileViewBytes describes the address range returned by MapViewOfFile.
func MappedFileViewBytes(addr uintptr, length int) []byte {
	var dummy byte
	// MapViewOfFile returns a uintptr that refers to memory outside the Go heap.
	ptr := unsafe.Pointer(uintptr(unsafe.Pointer(&dummy)) + (addr - uintptr(unsafe.Pointer(&dummy))))
	return unsafe.Slice((*byte)(ptr), length)
}
