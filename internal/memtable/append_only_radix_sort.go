package memtable

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
	"sync"
)

type appendOnlySortItem64 struct {
	key uint64
	idx int
}

var appendOnlySortItem64Pool sync.Pool

func getAppendOnlySortItems64(need int) (*[]appendOnlySortItem64, []appendOnlySortItem64) {
	if need <= 0 {
		return nil, nil
	}
	if need <= appendOnlyResetDropThresholdEntries {
		maxReuse := appendOnlyMaxReuseEntries(need)
		if appendOnlySortItemStrongBytes.Load() > 0 {
			appendOnlySortItemStrongMu.Lock()
			best := -1
			bestCap := 0
			for i := len(appendOnlySortItem64Strong) - 1; i >= 0; i-- {
				c := cap(*appendOnlySortItem64Strong[i])
				if c < need || c > maxReuse {
					continue
				}
				if best < 0 || c < bestCap {
					best = i
					bestCap = c
					if c == need {
						break
					}
				}
			}
			if best >= 0 {
				p := appendOnlySortItem64Strong[best]
				last := len(appendOnlySortItem64Strong) - 1
				appendOnlySortItem64Strong[best] = appendOnlySortItem64Strong[last]
				appendOnlySortItem64Strong[last] = nil
				appendOnlySortItem64Strong = appendOnlySortItem64Strong[:last]
				sz := uint64(cap(*p)) * appendOnlySortItem64Size
				if cur := appendOnlySortItemStrongBytes.Load(); cur >= sz {
					appendOnlySortItemStrongBytes.Store(cur - sz)
				} else {
					appendOnlySortItemStrongBytes.Store(0)
				}
				appendOnlySortItemStrongMu.Unlock()
				return p, (*p)[:0]
			}
			appendOnlySortItemStrongMu.Unlock()
		}
		if v := appendOnlySortItem64Pool.Get(); v != nil {
			if ptr, ok := v.(*[]appendOnlySortItem64); ok && ptr != nil {
				s := *ptr
				if cap(s) >= need && cap(s) <= maxReuse {
					return ptr, s[:0]
				}
			}
		}
	}
	s := make([]appendOnlySortItem64, 0, appendOnlySortItemAllocCap(need))
	return &s, s
}

func putAppendOnlySortItems64(ptr *[]appendOnlySortItem64, items []appendOnlySortItem64) {
	if ptr == nil || cap(items) == 0 || cap(items) > appendOnlyResetDropThresholdEntries {
		return
	}
	*ptr = items[:0]
	sz := uint64(cap(items)) * appendOnlySortItem64Size
	if sz > 0 && sz <= appendOnlySortItemStrongPoolMaxBytes {
		appendOnlySortItemStrongMu.Lock()
		cur := appendOnlySortItemStrongBytes.Load()
		if cur+sz <= appendOnlySortItemStrongPoolMaxBytes {
			appendOnlySortItem64Strong = append(appendOnlySortItem64Strong, ptr)
			appendOnlySortItemStrongBytes.Store(cur + sz)
			appendOnlySortItemStrongMu.Unlock()
			return
		}
		appendOnlySortItemStrongMu.Unlock()
	}
	appendOnlySortItem64Pool.Put(ptr)
}

func insertionSortAppendOnlySortItems64(items []appendOnlySortItem64) {
	for i := 1; i < len(items); i++ {
		cur := items[i]
		j := i - 1
		for j >= 0 && items[j].key > cur.key {
			items[j+1] = items[j]
			j--
		}
		items[j+1] = cur
	}
}

// sortAppendOnlySortItems64 sorts pointer-free (uint64, int) pairs in ascending
// key order using an adaptive 8-bit LSD radix sort that skips any byte position
// where all keys share the same byte value.
func sortAppendOnlySortItems64(items []appendOnlySortItem64) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 48 {
		insertionSortAppendOnlySortItems64(items)
		return
	}
	if n < 256 {
		slices.SortFunc(items, func(a, b appendOnlySortItem64) int {
			if a.key < b.key {
				return -1
			}
			if a.key > b.key {
				return 1
			}
			return 0
		})
		return
	}

	// Compute all 8 byte histograms in a single pass and skip constant bytes.
	var hist [8][256]int
	for i := range items {
		k := items[i].key
		hist[0][byte(k)]++
		hist[1][byte(k>>8)]++
		hist[2][byte(k>>16)]++
		hist[3][byte(k>>24)]++
		hist[4][byte(k>>32)]++
		hist[5][byte(k>>40)]++
		hist[6][byte(k>>48)]++
		hist[7][byte(k>>56)]++
	}

	scratchPtr, scratchBuf := getAppendOnlySortItems64(n)
	scratch := scratchBuf[:n]
	defer putAppendOnlySortItems64(scratchPtr, scratchBuf)

	src := items
	dst := scratch
	swapped := false
	for pass := 0; pass < 8; pass++ {
		h := &hist[pass]
		// If any single bucket contains all n elements, this byte is constant.
		shift := uint(pass * 8)
		if h[byte(src[0].key>>shift)] == n {
			continue
		}
		var off [256]int
		sum := 0
		for b := 0; b < 256; b++ {
			off[b] = sum
			sum += h[b]
		}
		for i := range src {
			item := src[i]
			b := byte(item.key >> shift)
			pos := off[b]
			off[b] = pos + 1
			dst[pos] = item
		}
		src, dst = dst, src
		swapped = !swapped
	}
	if swapped {
		copy(items, src)
	}
}

func insertionSortAppendOnlySortItems(items []appendOnlySortItem, depth int) {
	for i := 1; i < len(items); i++ {
		cur := items[i]
		j := i - 1
		for j >= 0 && compareAppendOnlyKeyFrom(items[j].key, cur.key, depth) > 0 {
			items[j+1] = items[j]
			j--
		}
		items[j+1] = cur
	}
}

func compareAppendOnlyKeyFrom(a, b []byte, depth int) int {
	if depth > 0 {
		if depth >= len(a) {
			if depth >= len(b) {
				return 0
			}
			return -1
		}
		if depth >= len(b) {
			return 1
		}
		a = a[depth:]
		b = b[depth:]
	}
	return bytes.Compare(a, b)
}

// sortAppendOnlySortItems sorts arbitrary byte keys in ascending order using
// a pooled-scratch 256-way MSD radix sort with common-prefix skipping for
// large memtables (>=256 items), falling back to insertion/pdqsort on small slices.
func sortAppendOnlySortItems(items []appendOnlySortItem) {
	n := len(items)
	if n <= 1 {
		return
	}
	if n <= 32 {
		insertionSortAppendOnlySortItems(items, 0)
		return
	}
	if n < 256 {
		slices.SortFunc(items, func(a, b appendOnlySortItem) int {
			return bytes.Compare(a.key, b.key)
		})
		return
	}
	scratchPtr, scratchBuf := getAppendOnlySortItems(n)
	scratch := scratchBuf[:n]
	defer putAppendOnlySortItems(scratchPtr, scratch)
	msdRadixSortAppendOnlyItems(items, scratch, 0)
}

func appendOnlyCommonPrefixLen(a, b []byte, start int) int {
	limit := len(a)
	if len(b) < limit {
		limit = len(b)
	}
	i := start
	for i+8 <= limit {
		diff := binary.LittleEndian.Uint64(a[i:i+8]) ^ binary.LittleEndian.Uint64(b[i:i+8])
		if diff != 0 {
			return i + bits.TrailingZeros64(diff)/8
		}
		i += 8
	}
	for i < limit && a[i] == b[i] {
		i++
	}
	return i
}

func msdRadixSortAppendOnlyItems(items, scratch []appendOnlySortItem, depth int) {
	msdRadixSortAppendOnlyItemsPingPong(items, scratch, depth, false)
}

func msdRadixSortAppendOnlyItemsPingPong(src, dst []appendOnlySortItem, depth int, resultInDst bool) {
	n := len(src)
	if n <= 32 {
		insertionSortAppendOnlySortItems(src, depth)
		if resultInDst {
			copy(dst[:n], src)
		}
		return
	}
	// Skip shared common prefix across this bucket in a single pass.
	first := src[0].key
	commonLen := len(first)
	allEqual := true
	for i := 1; i < n; i++ {
		k := src[i].key
		if len(k) < commonLen {
			commonLen = len(k)
			allEqual = false
		} else if len(k) != len(first) {
			allEqual = false
		}
		if commonLen > depth {
			lcp := appendOnlyCommonPrefixLen(first[:commonLen], k, depth)
			if lcp < commonLen {
				commonLen = lcp
				allEqual = false
			}
		}
		if commonLen == depth && !allEqual {
			break
		}
	}
	depth = commonLen
	if allEqual {
		if resultInDst {
			copy(dst[:n], src)
		}
		return
	}

	// 257 buckets: 0 = key exhausted (len <= depth), 1..256 = byte value + 1.
	var counts [257]int
	for i := 0; i < n; i++ {
		k := src[i].key
		if depth >= len(k) {
			counts[0]++
		} else {
			counts[int(k[depth])+1]++
		}
	}
	var curs [257]int
	sum := 0
	for b := 0; b < 257; b++ {
		curs[b] = sum
		sum += counts[b]
	}
	for i := 0; i < n; i++ {
		item := src[i]
		k := item.key
		var b int
		if depth < len(k) {
			b = int(k[depth]) + 1
		}
		pos := curs[b]
		curs[b] = pos + 1
		dst[pos] = item
	}

	if !resultInDst && counts[0] > 0 {
		copy(src[:counts[0]], dst[:counts[0]])
	}

	nextDepth := depth + 1
	for b := 1; b < 257; b++ {
		c := counts[b]
		if c == 0 {
			continue
		}
		hi := curs[b]
		lo := hi - c
		if c == 1 {
			if !resultInDst {
				src[lo] = dst[lo]
			}
			continue
		}
		if c <= 32 {
			insertionSortAppendOnlySortItems(dst[lo:hi], nextDepth)
			if !resultInDst {
				copy(src[lo:hi], dst[lo:hi])
			}
		} else {
			msdRadixSortAppendOnlyItemsPingPong(dst[lo:hi], src[lo:hi], nextDepth, !resultInDst)
		}
	}
}
