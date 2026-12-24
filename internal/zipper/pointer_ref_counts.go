package zipper

import (
	"math"

	"treedb.dev/engine/page"
)

const (
	pointerRefCountsInlineCapacity        = 8
	pointerRefCountsGroupedInlineCapacity = 4
	pointerRefCountsMaxGroupedFrames      = 65536
)

const (
	// PointerRefFlagHasGrouped indicates at least one counted pointer referenced
	// a grouped value-log record (whose physical bytes are deduplicated across
	// sibling pointers during reachability scans).
	PointerRefFlagHasGrouped uint8 = 1 << iota
	// PointerRefFlagUnknownLen indicates at least one counted pointer lacked an
	// inline record-length hint (or overflowed uint64 byte accumulation).
	PointerRefFlagUnknownLen
)

type pointerRefCountEntry struct {
	fileID         uint32
	count          uint64
	ungroupedCount uint64
	bytes          uint64
	flags          uint8
}

type pointerRefMapValue struct {
	count          uint64
	ungroupedCount uint64
	bytes          uint64
	flags          uint8
}

type pointerRefGroupedKey struct {
	fileID uint32
	offset uint64
}

type pointerRefGroupedEntry struct {
	fileID uint32
	offset uint64
	count  uint64
}

// PointerRefCounts is an apply-attempt-local count of pointer references (and
// optional inline-hint physical byte totals) by file ID. Typical batches stay
// in the inline representation; unusually wide batches promote to a map.
type PointerRefCounts struct {
	inline            [pointerRefCountsInlineCapacity]pointerRefCountEntry
	inlineN           uint8
	counts            map[uint32]pointerRefMapValue
	groupedInline     [pointerRefCountsGroupedInlineCapacity]pointerRefGroupedEntry
	groupedInlineN    uint8
	grouped           map[pointerRefGroupedKey]uint64
	groupedOverflowed bool
}

func (c *PointerRefCounts) addWithBytes(fileID uint32, count uint64, byteSum uint64, flags uint8) {
	ungroupedCount := count
	if flags&PointerRefFlagHasGrouped != 0 {
		ungroupedCount = 0
	}
	c.addWithCounts(fileID, count, ungroupedCount, byteSum, flags)
}

func (c *PointerRefCounts) addWithCounts(fileID uint32, count uint64, ungroupedCount uint64, byteSum uint64, flags uint8) {
	if c == nil || fileID == 0 || count == 0 {
		return
	}
	if c.counts == nil {
		for i := uint8(0); i < c.inlineN; i++ {
			if c.inline[i].fileID == fileID {
				c.inline[i].count += count
				c.inline[i].ungroupedCount += ungroupedCount
				c.inline[i].flags |= flags
				if c.inline[i].flags&PointerRefFlagUnknownLen == 0 {
					if byteSum > math.MaxUint64-c.inline[i].bytes {
						c.inline[i].flags |= PointerRefFlagUnknownLen
						c.inline[i].bytes = 0
					} else {
						c.inline[i].bytes += byteSum
					}
				} else {
					c.inline[i].bytes = 0
				}
				return
			}
		}
		if int(c.inlineN) < len(c.inline) {
			if flags&PointerRefFlagUnknownLen != 0 {
				byteSum = 0
			}
			c.inline[c.inlineN] = pointerRefCountEntry{
				fileID:         fileID,
				count:          count,
				ungroupedCount: ungroupedCount,
				bytes:          byteSum,
				flags:          flags,
			}
			c.inlineN++
			return
		}
		c.counts = make(map[uint32]pointerRefMapValue, pointerRefCountsInlineCapacity*2)
		for i := uint8(0); i < c.inlineN; i++ {
			entry := c.inline[i]
			c.counts[entry.fileID] = pointerRefMapValue{
				count:          entry.count,
				ungroupedCount: entry.ungroupedCount,
				bytes:          entry.bytes,
				flags:          entry.flags,
			}
			c.inline[i] = pointerRefCountEntry{}
		}
		c.inlineN = 0
	}
	cur := c.counts[fileID]
	cur.count += count
	cur.ungroupedCount += ungroupedCount
	cur.flags |= flags
	if cur.flags&PointerRefFlagUnknownLen == 0 {
		if byteSum > math.MaxUint64-cur.bytes {
			cur.flags |= PointerRefFlagUnknownLen
			cur.bytes = 0
		} else {
			cur.bytes += byteSum
		}
	} else {
		cur.bytes = 0
	}
	c.counts[fileID] = cur
}

func (c *PointerRefCounts) addGroupedFrame(fileID uint32, offset uint64, count uint64) {
	if c == nil || fileID == 0 || count == 0 || c.groupedOverflowed {
		return
	}
	if offset < 4 {
		c.markGroupedOverflowed()
		return
	}
	if c.grouped == nil {
		for i := uint8(0); i < c.groupedInlineN; i++ {
			if c.groupedInline[i].fileID == fileID && c.groupedInline[i].offset == offset {
				if count > math.MaxUint64-c.groupedInline[i].count {
					c.markGroupedOverflowed()
					return
				}
				c.groupedInline[i].count += count
				return
			}
		}
		if int(c.groupedInlineN) < len(c.groupedInline) {
			c.groupedInline[c.groupedInlineN] = pointerRefGroupedEntry{
				fileID: fileID,
				offset: offset,
				count:  count,
			}
			c.groupedInlineN++
			return
		}
		c.grouped = make(map[pointerRefGroupedKey]uint64, pointerRefCountsGroupedInlineCapacity*2)
		for i := uint8(0); i < c.groupedInlineN; i++ {
			e := c.groupedInline[i]
			c.grouped[pointerRefGroupedKey{fileID: e.fileID, offset: e.offset}] = e.count
			c.groupedInline[i] = pointerRefGroupedEntry{}
		}
		c.groupedInlineN = 0
	}
	key := pointerRefGroupedKey{fileID: fileID, offset: offset}
	if cur, exists := c.grouped[key]; exists {
		if count > math.MaxUint64-cur {
			c.markGroupedOverflowed()
			return
		}
		c.grouped[key] = cur + count
		return
	}
	if len(c.grouped) >= pointerRefCountsMaxGroupedFrames {
		c.markGroupedOverflowed()
		return
	}
	c.grouped[key] = count
}

func (c *PointerRefCounts) markGroupedOverflowed() {
	c.groupedOverflowed = true
	c.grouped = nil
	if c.groupedInlineN > 0 {
		clear(c.groupedInline[:c.groupedInlineN])
		c.groupedInlineN = 0
	}
}

func (c *PointerRefCounts) add(fileID uint32, count uint64) {
	c.addWithCounts(fileID, count, count, 0, PointerRefFlagUnknownLen)
}

func (c *PointerRefCounts) addPtr(ptr page.ValuePtr) {
	if c == nil || ptr.FileID == 0 {
		return
	}
	if page.ValuePtrIsGrouped(ptr) {
		if ptr.Offset < 4 {
			c.addWithCounts(ptr.FileID, 1, 0, 0, PointerRefFlagHasGrouped|PointerRefFlagUnknownLen)
			return
		}
		c.addWithCounts(ptr.FileID, 1, 0, 0, PointerRefFlagHasGrouped)
		c.addGroupedFrame(ptr.FileID, ptr.Offset, 1)
		return
	}
	hint := page.ValuePtrRecordLength(ptr)
	if hint == 0 {
		c.addWithCounts(ptr.FileID, 1, 1, 0, PointerRefFlagUnknownLen)
		return
	}
	c.addWithCounts(ptr.FileID, 1, 1, uint64(hint)+4, 0)
}

func (c *PointerRefCounts) merge(src *PointerRefCounts) {
	if c == nil || src == nil {
		return
	}
	src.ForEachWithUngroupedBytes(func(fileID uint32, count, ungroupedCount, byteSum uint64, flags uint8) bool {
		c.addWithCounts(fileID, count, ungroupedCount, byteSum, flags)
		return true
	})
	if src.groupedOverflowed {
		c.markGroupedOverflowed()
		return
	}
	if !c.groupedOverflowed {
		src.ForEachGroupedFrame(func(fileID uint32, offset uint64, count uint64) bool {
			c.addGroupedFrame(fileID, offset, count)
			return !c.groupedOverflowed
		})
	}
}

// Count returns the number of removed pointer references for fileID.
func (c *PointerRefCounts) Count(fileID uint32) uint64 {
	if c == nil || fileID == 0 {
		return 0
	}
	if c.counts != nil {
		return c.counts[fileID].count
	}
	for i := uint8(0); i < c.inlineN; i++ {
		if c.inline[i].fileID == fileID {
			return c.inline[i].count
		}
	}
	return 0
}

// ForEach visits each non-zero file count until fn returns false.
func (c *PointerRefCounts) ForEach(fn func(fileID uint32, count uint64) bool) {
	if c == nil || fn == nil {
		return
	}
	if c.counts != nil {
		for fileID, v := range c.counts {
			if v.count != 0 && !fn(fileID, v.count) {
				return
			}
		}
		return
	}
	for i := uint8(0); i < c.inlineN; i++ {
		entry := c.inline[i]
		if entry.count != 0 && !fn(entry.fileID, entry.count) {
			return
		}
	}
}

// ForEachWithBytes visits each non-zero file count along with its accumulated
// physical byte sum (recordLen + 4 per ungrouped pointer) and flags until fn
// returns false.
func (c *PointerRefCounts) ForEachWithBytes(fn func(fileID uint32, count, byteSum uint64, flags uint8) bool) {
	if c == nil || fn == nil {
		return
	}
	if c.counts != nil {
		for fileID, v := range c.counts {
			if v.count != 0 && !fn(fileID, v.count, v.bytes, v.flags) {
				return
			}
		}
		return
	}
	for i := uint8(0); i < c.inlineN; i++ {
		entry := c.inline[i]
		if entry.count != 0 && !fn(entry.fileID, entry.count, entry.bytes, entry.flags) {
			return
		}
	}
}

// ForEachWithUngroupedBytes visits each non-zero file count along with its
// ungrouped pointer count, accumulated ungrouped physical byte sum
// (recordLen + 4 per ungrouped pointer), and flags until fn returns false.
func (c *PointerRefCounts) ForEachWithUngroupedBytes(fn func(fileID uint32, count, ungroupedCount, byteSum uint64, flags uint8) bool) {
	if c == nil || fn == nil {
		return
	}
	if c.counts != nil {
		for fileID, v := range c.counts {
			if v.count != 0 && !fn(fileID, v.count, v.ungroupedCount, v.bytes, v.flags) {
				return
			}
		}
		return
	}
	for i := uint8(0); i < c.inlineN; i++ {
		entry := c.inline[i]
		if entry.count != 0 && !fn(entry.fileID, entry.count, entry.ungroupedCount, entry.bytes, entry.flags) {
			return
		}
	}
}

// ForEachGroupedFrame visits each distinct retired grouped frame (fileID,
// offset) and its retired pointer count. Returns false if grouped-frame
// tracking overflowed its per-batch bound and callers must fail closed.
func (c *PointerRefCounts) ForEachGroupedFrame(fn func(fileID uint32, offset uint64, count uint64) bool) bool {
	if c == nil {
		return true
	}
	if c.groupedOverflowed {
		return false
	}
	if fn == nil {
		return true
	}
	if c.grouped != nil {
		for key, count := range c.grouped {
			if count != 0 && !fn(key.fileID, key.offset, count) {
				return true
			}
		}
		return true
	}
	for i := uint8(0); i < c.groupedInlineN; i++ {
		entry := c.groupedInline[i]
		if entry.count != 0 && !fn(entry.fileID, entry.offset, entry.count) {
			return true
		}
	}
	return true
}
