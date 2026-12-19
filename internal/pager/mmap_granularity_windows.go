//go:build windows
// +build windows

package pager

import (
	"os"

	"treedb.dev/internal/winmmap"
)

func mmapOffsetGranularity() int64 {
	if granularity := winmmap.OffsetGranularity(); granularity > 0 {
		return granularity
	}
	return int64(os.Getpagesize())
}
