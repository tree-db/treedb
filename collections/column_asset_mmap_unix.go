//go:build darwin || linux || freebsd || netbsd || openbsd

package collections

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func mmapColumnPhysicalAssetFile(file *os.File) ([]byte, error) {
	if file == nil {
		return nil, os.ErrInvalid
	}
	fd := int(file.Fd())
	var stat syscall.Stat_t
	for {
		err := syscall.Fstat(fd, &stat)
		if err == nil {
			break
		}
		if err != syscall.EINTR {
			return nil, err
		}
	}
	size := stat.Size
	if size <= 0 || size > int64(maxCollectionInt) {
		return nil, os.ErrInvalid
	}
	return mmapColumnPhysicalAssetFilePrefix(file, size)
}

func mmapColumnPhysicalAssetFilePrefix(file *os.File, size int64) ([]byte, error) {
	if file == nil || size <= 0 || size > int64(maxCollectionInt) {
		return nil, os.ErrInvalid
	}
	mapped, err := syscall.Mmap(int(file.Fd()), 0, int(size), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	// Leave OS default MADV_NORMAL adaptive readahead enabled: Linux keeps
	// small scattered header/metadata reads tight while ramping sequential
	// multi-page section scans to 128-256 KiB instead of forcing 4 KiB
	// single-page faults under blanket MADV_RANDOM (which severely throttles
	// IOPS-limited block storage such as gp2 EBS on cold scans).
	return mapped, nil
}

const columnAssetMadviseWillNeedMinBytes int64 = 4 << 10
const columnAssetMadvisePrefetchMinBytes int64 = 4 << 10

func columnAssetMadviseWillNeedRange(mappedLen, off, length, pageSize int64) (start, alignedEnd int64, ok bool) {
	return columnAssetMadviseWillNeedRangeWithMin(mappedLen, off, length, pageSize, columnAssetMadviseWillNeedMinBytes)
}

func columnAssetMadviseWillNeedRangeWithMin(mappedLen, off, length, pageSize, minBytes int64) (start, alignedEnd int64, ok bool) {
	if minBytes < 1 {
		minBytes = 1
	}
	if mappedLen <= 0 || length < minBytes || off < 0 || off >= mappedLen {
		return 0, 0, false
	}
	end := off + length
	if end < off || end > mappedLen {
		end = mappedLen
	}
	if pageSize <= 0 || pageSize&(pageSize-1) != 0 {
		pageSize = 4096
	}
	start = off &^ (pageSize - 1)
	if end > mappedLen-(pageSize-1) {
		alignedEnd = mappedLen
	} else {
		alignedEnd = (end + pageSize - 1) &^ (pageSize - 1)
		if alignedEnd < end || alignedEnd > mappedLen {
			alignedEnd = mappedLen
		}
	}
	if start >= alignedEnd {
		return 0, 0, false
	}
	return start, alignedEnd, true
}

func madviseColumnAssetWillNeed(mapped []byte, off, length int64) {
	madviseColumnAssetWillNeedMin(mapped, off, length, columnAssetMadviseWillNeedMinBytes)
}

func madviseColumnAssetWillNeedMin(mapped []byte, off, length, minBytes int64) {
	start, alignedEnd, ok := columnAssetMadviseWillNeedRangeWithMin(int64(len(mapped)), off, length, int64(os.Getpagesize()), minBytes)
	if !ok {
		return
	}
	_ = unix.Madvise(mapped[start:alignedEnd], unix.MADV_WILLNEED)
}

func columnAssetVerifiedChecksumFileIdentityFromFile(file *os.File) columnAssetVerifiedChecksumFileIdentity {
	if file == nil {
		return columnAssetVerifiedChecksumFileIdentity{}
	}
	fd := int(file.Fd())
	var stat syscall.Stat_t
	for {
		err := syscall.Fstat(fd, &stat)
		if err == nil {
			return columnAssetVerifiedChecksumFileIdentity{
				dev:             uint64(stat.Dev),
				ino:             uint64(stat.Ino),
				size:            stat.Size,
				modTimeUnixNano: columnAssetStatModTimeUnixNano(&stat),
				valid:           true,
			}
		}
		if err != syscall.EINTR {
			return columnAssetVerifiedChecksumFileIdentity{}
		}
	}
}

func columnGenerationSummaryFileStampFromStat(stat *syscall.Stat_t) columnGenerationSummaryFileStamp {
	if stat == nil {
		return columnGenerationSummaryFileStamp{}
	}
	return columnGenerationSummaryFileStamp{
		dev:            uint64(stat.Dev),
		ino:            uint64(stat.Ino),
		size:           stat.Size,
		modTimeNano:    columnAssetStatModTimeUnixNano(stat),
		changeTimeNano: columnAssetStatChangeTimeUnixNano(stat),
		valid:          true,
	}
}

func statColumnGenerationSummaryFile(path string) (columnGenerationSummaryFileStamp, bool, error) {
	var stat syscall.Stat_t
	for {
		err := syscall.Stat(path, &stat)
		if err == nil {
			break
		}
		if err == syscall.EINTR {
			continue
		}
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, os.ErrNotExist) {
			return columnGenerationSummaryFileStamp{}, false, nil
		}
		return columnGenerationSummaryFileStamp{}, false, err
	}
	if stat.Mode&syscall.S_IFMT == syscall.S_IFDIR {
		return columnGenerationSummaryFileStamp{}, false, fmt.Errorf("collections: corrupt column generation summary %q is a directory", path)
	}
	if stat.Size > columnGenerationSummaryMaxFileBytes {
		return columnGenerationSummaryFileStamp{}, true, fmt.Errorf("collections: corrupt column generation summary %q: size=%d exceeds max %d", path, stat.Size, columnGenerationSummaryMaxFileBytes)
	}
	return columnGenerationSummaryFileStampFromStat(&stat), true, nil
}

func columnGenerationSummaryFileStampFromFile(path string, f *os.File) (columnGenerationSummaryFileStamp, error) {
	if f == nil {
		return columnGenerationSummaryFileStamp{}, os.ErrInvalid
	}
	fd := int(f.Fd())
	var stat syscall.Stat_t
	for {
		err := syscall.Fstat(fd, &stat)
		if err == nil {
			break
		}
		if err != syscall.EINTR {
			return columnGenerationSummaryFileStamp{}, err
		}
	}
	if stat.Mode&syscall.S_IFMT == syscall.S_IFDIR {
		return columnGenerationSummaryFileStamp{}, fmt.Errorf("collections: corrupt column generation summary %q is a directory", path)
	}
	if stat.Size > columnGenerationSummaryMaxFileBytes {
		return columnGenerationSummaryFileStamp{}, fmt.Errorf("collections: corrupt column generation summary %q: size=%d exceeds max %d", path, stat.Size, columnGenerationSummaryMaxFileBytes)
	}
	return columnGenerationSummaryFileStampFromStat(&stat), nil
}

func munmapColumnPhysicalAssetFile(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	return syscall.Munmap(data)
}
