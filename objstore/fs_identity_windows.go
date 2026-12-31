//go:build windows

package objstore

import (
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

type fsFileIdentity struct {
	volumeSerial  uint32
	fileIndexHigh uint32
	fileIndexLow  uint32
	sizeHigh      uint32
	sizeLow       uint32
	lastWriteHigh uint32
	lastWriteLow  uint32
	changeTime    int64
}

func fsFileIdentityOf(os.FileInfo) (fsFileIdentity, bool) {
	return fsFileIdentity{}, false
}

func fsFileIdentityOfFile(f *os.File, _ os.FileInfo) (fsFileIdentity, bool) {
	if f == nil {
		return fsFileIdentity{}, false
	}
	h := windows.Handle(f.Fd())
	var byHandle windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &byHandle); err != nil {
		return fsFileIdentity{}, false
	}
	var basic struct {
		CreationTime   int64
		LastAccessTime int64
		LastWriteTime  int64
		ChangeTime     int64
		FileAttributes uint32
		_              uint32
	}
	if err := windows.GetFileInformationByHandleEx(h, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&basic)), uint32(unsafe.Sizeof(basic))); err != nil {
		return fsFileIdentity{}, false
	}
	return fsFileIdentity{
		volumeSerial:  byHandle.VolumeSerialNumber,
		fileIndexHigh: byHandle.FileIndexHigh,
		fileIndexLow:  byHandle.FileIndexLow,
		sizeHigh:      byHandle.FileSizeHigh,
		sizeLow:       byHandle.FileSizeLow,
		lastWriteHigh: byHandle.LastWriteTime.HighDateTime,
		lastWriteLow:  byHandle.LastWriteTime.LowDateTime,
		changeTime:    basic.ChangeTime,
	}, true
}

func (id fsFileIdentity) fileSize() (int64, bool) {
	return int64(uint64(id.sizeHigh)<<32 | uint64(id.sizeLow)), true
}

const (
	fsKeepTempOpenAcrossRename = false
	// Windows NTFS FileBasicInfo.ChangeTime uses the coarse ~15.6ms system timer
	// tick rather than a monotonic change sequence, so a same-size in-place
	// overwrite with restored mtime within the same tick leaves fsFileIdentity
	// unchanged. Do not serve cached ETags across opens on Windows.
	fsETagCacheIdentityReliable = false
)
