//go:build !(darwin || linux || freebsd || netbsd || openbsd || windows)

package typedcolumn

import (
	"errors"
	"os"
)

func queryReadyBaseMmapSupported() bool { return false }

func mmapQueryReadyBaseFileRange(_ *os.File, _ int64, _ int) ([]byte, []byte, error) {
	return nil, nil, errors.New("typedcolumn: query-ready base mmap range is unsupported on this platform")
}

func munmapQueryReadyBaseFile(_ []byte) error { return nil }
