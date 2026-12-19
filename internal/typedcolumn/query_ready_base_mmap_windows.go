package typedcolumn

import (
	"math"
	"os"
	"runtime"

	"golang.org/x/sys/windows"

	"treedb.dev/internal/stableio"
)

func queryReadyBaseMmapSupported() bool { return stableio.MmapOffsetGranularity() > 0 }

func mmapQueryReadyBaseFileRange(file *os.File, offset int64, length int) (view, mapping []byte, err error) {
	if length <= 0 {
		return nil, nil, os.ErrInvalid
	}
	if _, err := queryReadyGenerationFileRange(file, offset, int64(length)); err != nil {
		return nil, nil, err
	}
	granularity := stableio.MmapOffsetGranularity()
	if granularity <= 0 {
		return nil, nil, windows.ERROR_MAPPED_ALIGNMENT
	}
	aligned := offset - offset%granularity
	prefix := offset - aligned
	if prefix > int64(math.MaxInt-length) {
		return nil, nil, os.ErrInvalid
	}
	mapping, err = stableio.MapFileReadOnly(file.Fd(), aligned, int(prefix)+length)
	runtime.KeepAlive(file)
	if err != nil {
		return nil, nil, err
	}
	return mapping[prefix:], mapping, nil
}

func munmapQueryReadyBaseFile(data []byte) error { return stableio.UnmapFileView(data) }
