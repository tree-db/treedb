//go:build !(darwin || linux || freebsd || netbsd || openbsd)

package collections

import (
	"errors"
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
