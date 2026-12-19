package remote

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"treedb.dev/internal/remotereader"
)

// SegmentCache lists the indexes of persistent blocks at the current
// alignment. Inventory is advisory. Reads always verify stored checksums.
type SegmentCache struct {
	Path            string
	Size, BlockSize int64
	Cached          []int64
}

type entryFile struct {
	name  string
	index int64
}

func (h *Handle) entries(seg Object) ([]entryFile, error) {
	if h.disk == nil {
		return nil, nil
	}
	first, err := h.disk.BlockPath(remotereader.BlockKey{SegmentSHA256: seg.SHA256, BlockSize: h.manifest.BlockSize})
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(first)
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []entryFile
	for _, f := range files {
		if !f.Type().IsRegular() {
			continue
		}
		base := f.Name()
		n, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(base, "blk-"), ".bin"), 10, 64)
		if err != nil || n < 0 || seg.Bytes <= 0 || n > (seg.Bytes-1)/h.manifest.BlockSize || base != "blk-"+strconv.FormatInt(n, 10)+".bin" {
			continue
		}
		out = append(out, entryFile{filepath.Join(dir, base), n})
	}
	return out, nil
}

// CacheInventory reports residency for this snapshot without reading payloads.
func (h *Handle) CacheInventory() ([]SegmentCache, error) {
	out := make([]SegmentCache, 0, len(h.manifest.Segments))
	for _, seg := range h.manifest.Segments {
		files, err := h.entries(seg)
		if err != nil {
			return nil, err
		}
		row := SegmentCache{Path: seg.Path, Size: seg.Bytes, BlockSize: h.manifest.BlockSize, Cached: make([]int64, 0, len(files))}
		for _, f := range files {
			row.Cached = append(row.Cached, f.index)
		}
		sort.Slice(row.Cached, func(i, j int) bool { return row.Cached[i] < row.Cached[j] })
		out = append(out, row)
	}
	return out, nil
}

func unlinkBlock(name string) error {
	err := os.Remove(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// EvictSegment drops persistent blocks of the specified logical path. Other
// handles sharing its content may refetch. In-flight reads may repopulate it.
func (h *Handle) EvictSegment(path string) error {
	for _, seg := range h.manifest.Segments {
		if seg.Path != path {
			continue
		}
		files, err := h.entries(seg)
		if err != nil {
			return err
		}
		for _, f := range files {
			if err := unlinkBlock(f.name); err != nil {
				return err
			}
		}
		return nil
	}
	return os.ErrNotExist
}

// EvictOldest removes a fraction of persistent blocks in write-time order.
// This does not affect resident memory or snapshots with unrelated content.
func (h *Handle) EvictOldest(fraction float64) error {
	if !(fraction > 0 && fraction <= 1) {
		return errors.New("expected fraction in (0,1]")
	}
	type block struct {
		name string
		when int64
	}
	var all []block
	seen := make(map[string]bool)
	for _, seg := range h.manifest.Segments {
		if seen[seg.SHA256] {
			continue
		}
		seen[seg.SHA256] = true
		files, err := h.entries(seg)
		if err != nil {
			return err
		}
		for _, f := range files {
			info, err := os.Lstat(f.name)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if info.Mode().IsRegular() {
				all = append(all, block{f.name, info.ModTime().UnixNano()})
			}
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].when < all[j].when })
	for _, b := range all[:int(math.Ceil(fraction*float64(len(all))))] {
		if err := unlinkBlock(b.name); err != nil {
			return err
		}
	}
	return nil
}
