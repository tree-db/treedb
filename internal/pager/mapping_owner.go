package pager

import (
	"errors"
	"math"
	"os"
	"unsafe"

	"treedb.dev/engine/page"
)

var ErrMappingAuthority = errors.New("pager: missing constructor mapping authority")

// mappingOwner is issued only by the physical mapping constructor. chunks is a
// read view, never a source of partial-unmap authority.
type mappingOwner struct {
	data           []byte
	extent, offset uintptr
	issued         bool
	subchunk       bool
}

// adaptiveMmapSpanTargetBytes caps the coalesced OS mmap span size when
// chunkSize is smaller than 4 MiB (for example 256 KiB default/embedded chunks).
// Coalescing up to 4 MiB per mmap prevents Linux vm.max_map_count (65530)
// exhaustion on multi-gigabyte index.db files while preserving 256 KiB initial
// disk footprint for small databases.
const adaptiveMmapSpanTargetBytes int64 = 4 << 20

const (
	openMmapSpanMediumFileBytes int64 = 64 << 20
	openMmapSpanMediumTarget    int64 = 64 << 20
	openMmapSpanLargeFileBytes  int64 = 4 << 30
	openMmapSpanLargeTarget     int64 = 256 << 20

	growMmapSpanMediumFileBytes int64 = 256 << 20
	growMmapSpanMediumTarget    int64 = 16 << 20
	growMmapSpanLargeFileBytes  int64 = 4 << 30
	growMmapSpanLargeTarget     int64 = 64 << 20
)

func maxMmapSpanChunks(chunkSize int64) int {
	if !nativePartialMappingSupported() || chunkSize <= 0 || chunkSize >= adaptiveMmapSpanTargetBytes {
		return 1
	}
	if adaptiveMmapSpanTargetBytes%chunkSize != 0 {
		return 1
	}
	return int(adaptiveMmapSpanTargetBytes / chunkSize)
}

// openMmapSpanChunks returns the maximum number of chunks to coalesce into a
// single OS mmap call when opening an existing file of size fileSize. Small
// files keep the 4 MiB span target, while multi-gigabyte index.db files
// coalesce up to 256 MiB per mapping so they stay far below Linux's default
// vm.max_map_count (65530).
func openMmapSpanChunks(chunkSize, fileSize int64) int64 {
	if !nativePartialMappingSupported() || chunkSize <= 0 {
		return 1
	}
	target := adaptiveMmapSpanTargetBytes
	switch {
	case fileSize >= openMmapSpanLargeFileBytes:
		target = openMmapSpanLargeTarget
	case fileSize >= openMmapSpanMediumFileBytes:
		target = openMmapSpanMediumTarget
	}
	if chunkSize >= target || target%chunkSize != 0 {
		return int64(maxMmapSpanChunks(chunkSize))
	}
	maxIntBytes := int64(^uint(0) >> 1)
	if target > maxIntBytes {
		target = (maxIntBytes / chunkSize) * chunkSize
	}
	if target <= chunkSize {
		return 1
	}
	return target / chunkSize
}

// growMmapSpanTargetBytes returns the target OS mmap span size for incremental
// pager growth at fileBytes. Small/medium files preserve the 4 MiB span target,
// while multi-hundred-MiB and multi-GiB files coalesce growth up to 16 MiB and
// 64 MiB respectively so sustained live growth does not accumulate thousands
// of 4 MiB VMAs toward Linux's vm.max_map_count limit.
func growMmapSpanTargetBytes(chunkSize, fileBytes int64) int64 {
	if !nativePartialMappingSupported() || chunkSize <= 0 {
		return chunkSize
	}
	target := adaptiveMmapSpanTargetBytes
	switch {
	case fileBytes >= growMmapSpanLargeFileBytes:
		target = growMmapSpanLargeTarget
	case fileBytes >= growMmapSpanMediumFileBytes:
		target = growMmapSpanMediumTarget
	}
	maxIntBytes := int64(^uint(0) >> 1)
	if target > maxIntBytes {
		target = (maxIntBytes / chunkSize) * chunkSize
	}
	if chunkSize >= target || target%chunkSize != 0 {
		return chunkSize
	}
	return target
}

func growMmapSpanChunks(chunkSize, fileBytes int64) int {
	if chunkSize <= 0 {
		return 1
	}
	spanBytes := growMmapSpanTargetBytes(chunkSize, fileBytes)
	if spanBytes <= chunkSize {
		return 1
	}
	return int(spanBytes / chunkSize)
}

// ExpectedAllocatedSize returns the steady-state file size (in bytes) that an
// incrementally grown file-backed pager with chunkSize will allocate for pages
// logical pages, accounting for async pre-grow near chunk boundaries and
// adaptive mmap span coalescing once growth crosses span thresholds.
func ExpectedAllocatedSize(pages uint64, chunkSize int64) int64 {
	if chunkSize <= 0 {
		return 0
	}
	if pages == 0 {
		return chunkSize
	}
	if pages > uint64(math.MaxInt64/page.PageSize) {
		return math.MaxInt64
	}
	logicalBytes := int64(pages) * page.PageSize
	if logicalBytes > math.MaxInt64-(chunkSize-1) {
		return math.MaxInt64
	}
	target := ((logicalBytes + chunkSize - 1) / chunkSize) * chunkSize
	if chunkSize >= minAsyncPregrowChunkSize && target-logicalBytes < chunkSize/2 {
		if target > math.MaxInt64-chunkSize {
			return math.MaxInt64
		}
		target += chunkSize
	}
	if spanBytes := growMmapSpanTargetBytes(chunkSize, target); target > spanBytes && spanBytes > chunkSize {
		if target > math.MaxInt64-(spanBytes-1) {
			return math.MaxInt64
		}
		target = ((target + spanBytes - 1) / spanBytes) * spanBytes
	}
	return target
}

func mappingExtent(length int) (uintptr, error) {
	page := uintptr(os.Getpagesize())
	n := uintptr(length)
	if length <= 0 || n > ^uintptr(0)-(page-1) {
		return 0, ErrMappingAuthority
	}
	return (n + page - 1) / page * page, nil
}
func (m *mappingOwner) remaining() uintptr {
	if m == nil || m.offset > m.extent {
		return 0
	}
	return m.extent - m.offset
}
func (m *mappingOwner) matches(data []byte) bool {
	return m.issued && m.offset == 0 && len(data) > 0 && len(data) <= len(m.data) && unsafe.SliceData(data) == unsafe.SliceData(m.data)
}
