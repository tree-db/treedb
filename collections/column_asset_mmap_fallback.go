//go:build !(darwin || linux || freebsd || netbsd || openbsd)

package collections

import (
	"errors"
	"fmt"
	"os"
)

var errColumnPhysicalAssetMmapUnsupported = errors.New("collections: column asset mmap is not supported on this platform")

func mmapColumnPhysicalAssetFile(_ *os.File) ([]byte, error) {
	return nil, errColumnPhysicalAssetMmapUnsupported
}

func mmapColumnPhysicalAssetFilePrefix(_ *os.File, _ int64) ([]byte, error) {
	return nil, errColumnPhysicalAssetMmapUnsupported
}

func munmapColumnPhysicalAssetFile(_ []byte) error {
	return nil
}

const columnAssetMadvisePrefetchMinBytes int64 = 4 << 10

func madviseColumnAssetWillNeed(_ []byte, _, _ int64) {}

func madviseColumnAssetWillNeedMin(_ []byte, _, _, _ int64) {}

func statColumnGenerationSummaryFile(path string) (columnGenerationSummaryFileStamp, bool, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return columnGenerationSummaryFileStamp{}, false, nil
	}
	if err != nil {
		return columnGenerationSummaryFileStamp{}, false, err
	}
	if info.IsDir() {
		return columnGenerationSummaryFileStamp{}, false, fmt.Errorf("collections: corrupt column generation summary %q is a directory", path)
	}
	if info.Size() > columnGenerationSummaryMaxFileBytes {
		return columnGenerationSummaryFileStamp{}, true, fmt.Errorf("collections: corrupt column generation summary %q: size=%d exceeds max %d", path, info.Size(), columnGenerationSummaryMaxFileBytes)
	}
	// Unsupported platforms do not expose a stable dev/inode+ctime identity;
	// keep valid=false so cache hits never rely on size+mtime alone.
	return columnGenerationSummaryFileStamp{
		size:        info.Size(),
		modTimeNano: info.ModTime().UnixNano(),
		valid:       false,
	}, true, nil
}

func columnGenerationSummaryFileStampFromFile(path string, f *os.File) (columnGenerationSummaryFileStamp, error) {
	if f == nil {
		return columnGenerationSummaryFileStamp{}, os.ErrInvalid
	}
	info, err := f.Stat()
	if err != nil {
		return columnGenerationSummaryFileStamp{}, err
	}
	if info.IsDir() {
		return columnGenerationSummaryFileStamp{}, fmt.Errorf("collections: corrupt column generation summary %q is a directory", path)
	}
	if info.Size() > columnGenerationSummaryMaxFileBytes {
		return columnGenerationSummaryFileStamp{}, fmt.Errorf("collections: corrupt column generation summary %q: size=%d exceeds max %d", path, info.Size(), columnGenerationSummaryMaxFileBytes)
	}
	return columnGenerationSummaryFileStamp{
		size:        info.Size(),
		modTimeNano: info.ModTime().UnixNano(),
		valid:       false,
	}, nil
}
