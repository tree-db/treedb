//go:build windows
// +build windows

package pager

import (
	"os"

	"treedb.dev/internal/stableio"
)

func mmapOffsetGranularity() int64 {
	if granularity := stableio.MmapOffsetGranularity(); granularity > 0 {
		return granularity
	}
	return int64(os.Getpagesize())
}
