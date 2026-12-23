package zipper

import (
	"math"

	"treedb.dev/engine/page"
)

const pointerRefCountsInlineCapacity = 8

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
	fileID uint32
	count  uint64
	bytes  uint64
	flags  uint8
}

type pointerRefMapValue struct {
	count uint64
	bytes uint64
	flags uint8
}

// PointerRefCounts is an apply-attempt-local count of pointer references (and
// optional inline-hint physical byte totals) by file ID. Typical batches stay
// in the inline representation; unusually wide batches promote to a map.
type PointerRefCounts struct {
	inline  [pointerRefCountsInlineCapacity]pointerRefCountEntry
	inlineN uint8
	counts  map[uint32]pointerRefMapValue
}

func (c *PointerRefCounts) addWithBytes(fileID uint32, count uint64, byteSum uint64, flags uint8) {
	if c == nil || fileID == 0 || count == 0 {
		return
	}
	if c.counts == nil {
		for i := uint8(0); i < c.inlineN; i++ {
			if c.inline[i].fileID == fileID {
				c.inline[i].count += count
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
			c.inline[c.inlineN] = pointerRefCountEntry{fileID: fileID, count: count, bytes: byteSum, flags: flags}
			c.inlineN++
			return
		}
		c.counts = make(map[uint32]pointerRefMapValue, pointerRefCountsInlineCapacity*2)
		for i := uint8(0); i < c.inlineN; i++ {
			entry := c.inline[i]
			c.counts[entry.fileID] = pointerRefMapValue{count: entry.count, bytes: entry.bytes, flags: entry.flags}
			c.inline[i] = pointerRefCountEntry{}
		}
		c.inlineN = 0
	}
	cur := c.counts[fileID]
	cur.count += count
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

func (c *PointerRefCounts) add(fileID uint32, count uint64) {
	c.addWithBytes(fileID, count, 0, PointerRefFlagUnknownLen)
}

func (c *PointerRefCounts) addPtr(ptr page.ValuePtr) {
	if c == nil || ptr.FileID == 0 {
		return
	}
	if page.ValuePtrIsGrouped(ptr) && page.ValuePtrSubIndex(ptr) > 0 {
		c.addWithBytes(ptr.FileID, 1, 0, PointerRefFlagHasGrouped)
		return
	}
	hint := page.ValuePtrRecordLength(ptr)
	if hint == 0 {
		c.addWithBytes(ptr.FileID, 1, 0, PointerRefFlagUnknownLen)
		return
	}
	c.addWithBytes(ptr.FileID, 1, uint64(hint)+4, 0)
}

func (c *PointerRefCounts) merge(src *PointerRefCounts) {
	if c == nil || src == nil {
		return
	}
	src.ForEachWithBytes(func(fileID uint32, count, byteSum uint64, flags uint8) bool {
		c.addWithBytes(fileID, count, byteSum, flags)
		return true
	})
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
