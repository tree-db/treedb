package memtable

import (
	btree "treedb.dev/internal/cowbtree"
)

const cowSortedBatchPrevBufSize = 64

// COWSortedBatchCursor is a stack-allocatable, zero-heap-allocation forward
// galloping lookup cursor over an immutable *COWRoot. It preserves exact COW
// layer precedence:
//
//	L0 (delta) > L1 (l1) > bulk.runs[len-1] > ... > bulk.runs[0] > tree
//
// Usage:
//
//	var cur memtable.COWSortedBatchCursor
//	cur.Init(root)
//	rec, found := cur.LookupRaw(key) // or cur.Get(key)
//
// For monotonically non-decreasing keys (key >= prevKey), each layer advances
// from its saved lower-bound cursor using exponential galloping search, shared
// prefix skipping, run [minKey, maxKey] entered/exhausted bitmask tracking, and
// cowbtree leaf/ancestor pinning. Duplicate keys hit in O(1). If an out-of-order
// key (key < prevKey) is supplied, layer cursors reset transparently without
// panicking or corrupting results. Caller []byte slices are never retained.
type COWSortedBatchCursor struct {
	root              *COWRoot
	treeCursor        btree.BytesLeafCursor[cowValue]
	bulkPos           [cowBulkMaxRuns]int
	l0Pos             int
	l1Chunk           int
	l1Entry           int
	bulkExhausted     uint32
	bulkEntered       uint32
	bulkNeedRevalMask uint32
	bulkSkip          uint16
	l0Skip            uint16
	prevLen           int
	l0Exhausted       bool
	l0Entered         bool
	l1Exhausted       bool
	bulkAllExhausted  bool
	hasPrev           bool
	prevTruncated     bool
	prevBuf           [cowSortedBatchPrevBufSize]byte
}

// Init binds c to an immutable COWRoot and resets all layer cursor state.
// COWSortedBatchCursor borrows root without retaining a reference; the caller
// must keep the enclosing cut/view alive while using c or any records returned
// by LookupRaw/Get (including ValuePtr resolution). Pass Init(nil) to clear
// the root binding (Reset keeps the binding).
func (c *COWSortedBatchCursor) Init(root *COWRoot) {
	c.root = root
	c.resetLayers()
	c.hasPrev = false
	c.prevLen = 0
	c.prevTruncated = false
	if root != nil && len(root.delta) >= 2 {
		c.l0Skip = cowSharedPrefixU16(root.delta[0].key, root.delta[len(root.delta)-1].key)
	} else {
		c.l0Skip = 0
	}
	if root != nil && root.bulk != nil && len(root.bulk.runs) > 0 {
		c.bulkSkip = cowSharedPrefixU16(root.bulk.minKey, root.bulk.maxKey)
	} else {
		c.bulkSkip = 0
	}
	if root != nil && root.ordered == nil && root.tree != nil {
		c.treeCursor.Init(root.tree)
	} else {
		c.treeCursor.Init(nil)
	}
}

// Reset clears all layer cursor state while keeping the borrowed COWRoot
// binding. Call Init(nil) to release the binding.
func (c *COWSortedBatchCursor) Reset() {
	c.resetLayers()
	c.hasPrev = false
	c.prevLen = 0
	c.prevTruncated = false
}

func (c *COWSortedBatchCursor) resetLayers() {
	c.l0Pos = 0
	c.l0Exhausted = false
	c.l0Entered = false
	c.l1Chunk = 0
	c.l1Entry = 0
	c.l1Exhausted = false
	c.bulkExhausted = 0
	c.bulkEntered = 0
	c.bulkAllExhausted = false
	c.bulkNeedRevalMask = 0
	if c.root != nil && c.root.bulk != nil {
		n := len(c.root.bulk.runs)
		if n > cowBulkMaxRuns {
			n = cowBulkMaxRuns
		}
		for i := 0; i < n; i++ {
			c.bulkPos[i] = 0
		}
	}
	c.treeCursor.Reset()
}

// revalidateTruncatedL0L1 validates L0/L1 immutable owned string bounds when
// the previous or current key exceeds cowSortedBatchPrevBufSize. Bulk-run
// revalidation is deferred per-run via bulkNeedRevalMask inside advanceGet,
// avoiding O(runs) work on L0/L1 hits and newer-run hits.
func (c *COWSortedBatchCursor) revalidateTruncatedL0L1(r *COWRoot, key []byte) {
	if len(r.delta) > 0 {
		if c.l0Exhausted && cowKeyCompareFast(r.delta[len(r.delta)-1].key, key) >= 0 {
			c.l0Exhausted = false
			c.l0Pos = 0
			c.l0Entered = false
		} else if c.l0Pos > 0 && c.l0Pos <= len(r.delta) && cowKeyCompareFast(r.delta[c.l0Pos-1].key, key) >= 0 {
			c.l0Pos = 0
			c.l0Entered = false
		} else if c.l0Pos == 0 {
			c.l0Entered = false
		}
	}
	if r.l1 != nil && len(r.l1.chunks) > 0 {
		if c.l1Exhausted && cowKeyCompareFast(r.l1.maxKey, key) >= 0 {
			c.l1Exhausted = false
			c.l1Chunk = 0
			c.l1Entry = 0
		} else if c.l1Chunk < len(r.l1.chunks) {
			if cowKeyCompareFast(r.l1.chunks[c.l1Chunk].minKey, key) > 0 {
				if c.l1Chunk > 0 {
					prevEntries := r.l1.chunks[c.l1Chunk-1].entries
					if len(prevEntries) > 0 && cowKeyCompareFast(prevEntries[len(prevEntries)-1].key, key) < 0 {
						c.l1Entry = 0
						return
					}
				}
				c.l1Chunk = 0
				c.l1Entry = 0
			} else if c.l1Entry > 0 && c.l1Entry <= len(r.l1.chunks[c.l1Chunk].entries) &&
				cowKeyCompareFast(r.l1.chunks[c.l1Chunk].entries[c.l1Entry-1].key, key) >= 0 {
				c.l1Entry = 0
			}
		}
	}
}

// Get matches COWRoot.Get(key) bit-for-bit using the stateful forward cursor.
func (c *COWSortedBatchCursor) Get(key []byte) (COWRecord, bool) {
	return c.LookupRaw(key)
}

// LookupRaw resolves key across L0 > L1 > bulk.runs[len-1..0] > tree and
// preserves node.FlagTombstone records as (rec, true) with
// rec.Flags&node.FlagTombstone != 0, distinguishing logical tombstones from
// absent misses (COWRecord{}, false). Returned COWRecord strings are
// generation-owned borrowed aliases valid only while the caller retains the
// enclosing cut/view.
func (c *COWSortedBatchCursor) LookupRaw(key []byte) (COWRecord, bool) {
	r := c.root
	if r == nil {
		return COWRecord{}, false
	}
	if r.ordered != nil {
		return r.Get(key)
	}

	// Fail-safe monotonicity guard using inline prefix buffer (zero heap allocs,
	// never aliases caller []byte).
	if c.hasPrev {
		if !c.prevTruncated && len(key) <= cowSortedBatchPrevBufSize {
			if cowBytesCompareFast(key, c.prevBuf[:c.prevLen]) < 0 {
				c.resetLayers()
			}
			c.prevLen = copy(c.prevBuf[:], key)
		} else {
			cmpPrefix := cowBytesCompareFast(key, c.prevBuf[:c.prevLen])
			if cmpPrefix < 0 {
				c.resetLayers()
			} else if c.prevTruncated || len(key) > cowSortedBatchPrevBufSize {
				c.revalidateTruncatedL0L1(r, key)
				if r.bulk != nil && len(r.bulk.runs) > 0 {
					n := len(r.bulk.runs)
					if n > cowBulkMaxRuns {
						n = cowBulkMaxRuns
					}
					c.bulkNeedRevalMask = (uint32(1) << uint(n)) - 1
				}
			}
			if len(key) <= cowSortedBatchPrevBufSize {
				c.prevLen = copy(c.prevBuf[:], key)
				c.prevTruncated = false
			} else {
				c.prevLen = copy(c.prevBuf[:], key[:cowSortedBatchPrevBufSize])
				c.prevTruncated = true
			}
		}
	} else {
		c.hasPrev = true
		if len(key) <= cowSortedBatchPrevBufSize {
			c.prevLen = copy(c.prevBuf[:], key)
			c.prevTruncated = false
		} else {
			c.prevLen = copy(c.prevBuf[:], key[:cowSortedBatchPrevBufSize])
			c.prevTruncated = true
		}
	}

	// Layer 1: L0 delta (highest precedence).
	if len(r.delta) > 0 && !c.l0Exhausted {
		if cowKeyCompareFast(r.delta[len(r.delta)-1].key, key) < 0 {
			c.l0Exhausted = true
			c.l0Pos = len(r.delta)
		} else if c.l0Entered || cowKeyCompareFast(r.delta[0].key, key) <= 0 {
			c.l0Entered = true
			idx, ok := cowDeltaAdvanceFindSkip(r.delta, c.l0Pos, key, int(c.l0Skip))
			c.l0Pos = idx
			if idx >= len(r.delta) {
				c.l0Exhausted = true
			}
			if ok {
				e := r.delta[idx]
				return e.value.record(e.key), true
			}
		}
	}

	// Layer 2: L1 chunked delta.
	if r.l1 != nil && !c.l1Exhausted {
		e, nextChunk, nextEntry, exhausted, ok := r.l1.advanceGet(c.l1Chunk, c.l1Entry, key)
		c.l1Chunk = nextChunk
		c.l1Entry = nextEntry
		c.l1Exhausted = exhausted
		if ok {
			return e.value.record(e.key), true
		}
	}

	// Layer 3: bulk runs (newest to oldest) with entered/exhausted bitmasks,
	// lazy per-run revalidation (bulkNeedRevalMask), and Bloom pruning.
	if r.bulk != nil && (!c.bulkAllExhausted || c.bulkNeedRevalMask != 0) {
		rec, allExhausted, ok := r.bulk.advanceGet(&c.bulkPos, &c.bulkExhausted, &c.bulkEntered, &c.bulkNeedRevalMask, int(c.bulkSkip), key)
		c.bulkAllExhausted = allExhausted
		if ok {
			return rec, true
		}
	}

	// Layer 4: base cowbtree (lowest precedence).
	if r.tree == nil || r.tree.Len() == 0 {
		return COWRecord{}, false
	}
	k, v, found := c.treeCursor.Get(key)
	if !found {
		return COWRecord{}, false
	}
	return v.record(k), true
}
