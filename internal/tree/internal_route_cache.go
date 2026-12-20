package tree

import (
	"bytes"
	"encoding/binary"
	"math"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

// packPrefix4 packs the first 4 bytes of b into a big-endian uint32,
// zero-padding on the right when len(b) < 4.
func packPrefix4(b []byte) uint32 {
	if len(b) >= 4 {
		return binary.BigEndian.Uint32(b)
	}
	var v uint32
	if len(b) > 0 {
		v = uint32(b[0]) << 24
		if len(b) > 1 {
			v |= uint32(b[1]) << 16
			if len(b) > 2 {
				v |= uint32(b[2]) << 8
			}
		}
	}
	return v
}

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

// buildInternalRouteEntry decodes a verified B+Tree internal page whose
// children are all pager page IDs (ChildRefPage) into an immutable,
// key-agnostic, GC-friendly InternalRouteEntry. Returns nil with zero
// allocations for ineligible pages (leaf pages, leaf-log-ref internal pages,
// empty pages, or malformed pages with empty non-first / non-monotonic
// separator keys that would violate searchKeyPrefixBounds monotonicity).
func buildInternalRouteEntry(pageID uint64, n *node.Node) *pager.InternalRouteEntry {
	if n == nil || n.Type() != page.PageTypeInternal || n.InternalLeafLogRefsEnabled() {
		return nil
	}
	count := n.Count()
	if count == 0 {
		return nil
	}
	low, high, hasFence, err := n.InternalFenceBounds()
	if err != nil {
		return nil
	}

	firstKey, firstRef, err := n.GetInternalEntryRefView(0)
	if err != nil || firstRef.Kind != page.ChildRefPage {
		return nil
	}

	var prefixStack [512]byte
	var prefix []byte
	if len(firstKey) <= len(prefixStack) {
		prefix = prefixStack[:len(firstKey)]
		copy(prefix, firstKey)
	} else {
		prefix = make([]byte, len(firstKey))
		copy(prefix, firstKey)
	}

	// Track previous key on stack so empty non-first or out-of-order separators
	// are rejected before allocating route buffers (with pass 2 catching keys > 512 B).
	var prevStack [512]byte
	prevLen := -1
	if len(firstKey) <= len(prevStack) {
		copy(prevStack[:len(firstKey)], firstKey)
		prevLen = len(firstKey)
	}

	totalKeyBytes := len(firstKey)
	for i := uint16(1); i < count; i++ {
		k, ref, err := n.GetInternalEntryRefView(i)
		if err != nil || ref.Kind != page.ChildRefPage || len(k) == 0 {
			return nil
		}
		if prevLen >= 0 && bytes.Compare(prevStack[:prevLen], k) >= 0 {
			return nil
		}
		if len(k) <= len(prevStack) {
			copy(prevStack[:len(k)], k)
			prevLen = len(k)
		} else {
			prevLen = -1
		}
		totalKeyBytes += len(k)
		if len(prefix) > 0 {
			prefix = prefix[:commonPrefixLen(prefix, k)]
		}
	}

	prefixLen := len(prefix)
	totalSuffixBytes := totalKeyBytes - int(count)*prefixLen
	if totalSuffixBytes < 0 || totalSuffixBytes > math.MaxUint16 {
		return nil
	}

	lowLen := 0
	highLen := 0
	if hasFence {
		lowLen = len(low)
		highLen = len(high)
	}

	blobLen := prefixLen + totalSuffixBytes + lowLen + highLen
	var (
		blob       []byte
		prefixCopy []byte
		suffixData []byte
		fenceLow   []byte
		fenceHigh  []byte
	)
	if blobLen > 0 {
		blob = make([]byte, blobLen)
		off := 0
		if prefixLen > 0 {
			prefixCopy = blob[off : off+prefixLen : off+prefixLen]
			copy(prefixCopy, prefix)
			off += prefixLen
		}
		if totalSuffixBytes > 0 {
			suffixData = blob[off : off+totalSuffixBytes : off+totalSuffixBytes]
			off += totalSuffixBytes
		}
		if lowLen > 0 {
			fenceLow = blob[off : off+lowLen : off+lowLen]
			copy(fenceLow, low)
			off += lowLen
		}
		if highLen > 0 {
			fenceHigh = blob[off : off+highLen : off+highLen]
			copy(fenceHigh, high)
		}
	}

	suffixEnds := make([]uint16, count)
	keyPrefixes := make([]uint32, count)
	children := make([]uint64, count)
	childRoutes := make([]atomic.Pointer[pager.InternalRouteEntry], count)

	pos := 0
	prevStart := 0
	for i := uint16(0); i < count; i++ {
		k, ref, err := n.GetInternalEntryRefView(i)
		if err != nil || ref.Kind != page.ChildRefPage || len(k) < prefixLen {
			return nil
		}
		if i > 0 && len(k) == 0 {
			return nil
		}
		suffix := k[prefixLen:]
		if i > 0 && bytes.Compare(suffixData[prevStart:pos], suffix) >= 0 {
			return nil
		}
		if pos+len(suffix) > totalSuffixBytes {
			return nil
		}
		prevStart = pos
		copy(suffixData[pos:], suffix)
		pos += len(suffix)
		suffixEnds[i] = uint16(pos)
		keyPrefixes[i] = packPrefix4(suffix)
		children[i] = ref.Page
	}

	return &pager.InternalRouteEntry{
		PageID:         pageID,
		Prefix:         prefixCopy,
		SuffixData:     suffixData,
		SuffixEnds:     suffixEnds,
		KeyPrefixes:    keyPrefixes,
		Children:       children,
		ChildRoutes:    childRoutes,
		FenceLow:       fenceLow,
		FenceHigh:      fenceHigh,
		HasFenceBounds: hasFence,
	}
}

func searchInternalRouteSuffixBinary(suffixData []byte, suffixEnds []uint16, keySuffix []byte, lo, hi int) int {
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		start := 0
		if mid > 0 {
			start = int(suffixEnds[mid-1])
		}
		end := int(suffixEnds[mid])
		if bytes.Compare(suffixData[start:end], keySuffix) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0
	}
	return lo - 1
}

// searchKeyPrefixBoundsScalar returns the full tie range [lo, hi) in a sorted
// non-decreasing slice prefixes where:
//   - lo is the first index with prefixes[lo] >= kpfx (or len(prefixes))
//   - hi is the first index with prefixes[hi] > kpfx (or len(prefixes))
//
// For n <= 32, uses a branch-free 8-way unrolled scan.
// For n > 32, uses a two-level 32-entry block-sample + block scan tracking both
// (bL, bU) block bounds so multi-block tie runs spanning block boundaries (e.g.
// 31..32 or 63..64) resolve accurately with at most two 32-entry block scans.
func searchKeyPrefixBoundsScalar(prefixes []uint32, kpfx uint32) (int, int) {
	n := len(prefixes)
	kp := uint64(kpfx)
	kp1 := kp + 1
	if n <= 32 {
		return scanKeyPrefixBounds8(prefixes, kp, kp1)
	}
	numFull := n >> 5
	var bL, bU uint64
	for b := 0; b < numFull; b++ {
		p := uint64(prefixes[(b<<5)+31])
		bL += (p - kp) >> 63
		bU += (p - kp1) >> 63
	}
	if bL == bU {
		base := int(bL << 5)
		end := base + 32
		if end > n {
			end = n
		}
		if base >= end {
			return base, base
		}
		dL, dU := scanKeyPrefixBounds8(prefixes[base:end], kp, kp1)
		return base + dL, base + dU
	}
	// Tie run spans one or more 32-entry block boundaries:
	// lo lies in full block bL; hi lies in block bU (or tail when bU == numFull).
	baseL := int(bL << 5)
	dL := scanKeyPrefixLess8(prefixes[baseL:baseL+32], kp)
	baseU := int(bU << 5)
	endU := baseU + 32
	if endU > n {
		endU = n
	}
	var dU int
	if baseU < endU {
		dU = scanKeyPrefixLess8(prefixes[baseU:endU], kp1)
	}
	return baseL + dL, baseU + dU
}

func scanKeyPrefixBounds8(s []uint32, kp, kp1 uint64) (int, int) {
	n := len(s)
	var l, u uint64
	i := 0
	for ; i+8 <= n; i += 8 {
		c := s[i : i+8 : i+8]
		p0, p1, p2, p3 := uint64(c[0]), uint64(c[1]), uint64(c[2]), uint64(c[3])
		p4, p5, p6, p7 := uint64(c[4]), uint64(c[5]), uint64(c[6]), uint64(c[7])
		l += ((p0 - kp) >> 63) + ((p1 - kp) >> 63) + ((p2 - kp) >> 63) + ((p3 - kp) >> 63) +
			((p4 - kp) >> 63) + ((p5 - kp) >> 63) + ((p6 - kp) >> 63) + ((p7 - kp) >> 63)
		u += ((p0 - kp1) >> 63) + ((p1 - kp1) >> 63) + ((p2 - kp1) >> 63) + ((p3 - kp1) >> 63) +
			((p4 - kp1) >> 63) + ((p5 - kp1) >> 63) + ((p6 - kp1) >> 63) + ((p7 - kp1) >> 63)
	}
	for ; i < n; i++ {
		p := uint64(s[i])
		l += (p - kp) >> 63
		u += (p - kp1) >> 63
	}
	return int(l), int(u)
}

func scanKeyPrefixLess8(s []uint32, bound uint64) int {
	n := len(s)
	var c uint64
	i := 0
	for ; i+8 <= n; i += 8 {
		b := s[i : i+8 : i+8]
		c += ((uint64(b[0]) - bound) >> 63) + ((uint64(b[1]) - bound) >> 63) +
			((uint64(b[2]) - bound) >> 63) + ((uint64(b[3]) - bound) >> 63) +
			((uint64(b[4]) - bound) >> 63) + ((uint64(b[5]) - bound) >> 63) +
			((uint64(b[6]) - bound) >> 63) + ((uint64(b[7]) - bound) >> 63)
	}
	for ; i < n; i++ {
		c += (uint64(s[i]) - bound) >> 63
	}
	return int(c)
}

// searchInternalRouteIndex performs a 100% key-agnostic prefix-accelerated
// search over the packed suffix table in entry, returning the child index
// matching Node.SearchInternal(key) for any arbitrary byte key.
func searchInternalRouteIndex(entry *pager.InternalRouteEntry, key []byte) int {
	children := entry.Children
	if len(children) <= 1 {
		return 0
	}

	keySuffix := key
	if prefixLen := len(entry.Prefix); prefixLen > 0 {
		if len(key) < prefixLen {
			if bytes.Compare(entry.Prefix[:len(key)], key) < 0 {
				return len(children) - 1
			}
			return 0
		}
		cmp := bytes.Compare(entry.Prefix, key[:prefixLen])
		if cmp != 0 {
			if cmp < 0 {
				return len(children) - 1
			}
			return 0
		}
		keySuffix = key[prefixLen:]
	}

	suffixData := entry.SuffixData
	suffixEnds := entry.SuffixEnds
	n := len(suffixEnds)
	keyPrefixes := entry.KeyPrefixes
	if len(keyPrefixes) != n {
		return searchInternalRouteSuffixBinary(suffixData, suffixEnds, keySuffix, 0, n)
	}

	kpfx := packPrefix4(keySuffix)
	lo, hi := searchKeyPrefixBounds(keyPrefixes, kpfx)
	if lo == hi {
		if lo == 0 {
			return 0
		}
		return lo - 1
	}

	// Resolve ties inside [lo, hi) where every entry shares 4-byte prefix kpfx.
	// When len(suffix) <= 4 or len(keySuffix) <= 4, equal zero-padded 4-byte
	// prefixes guarantee the shorter slice is a prefix of the longer one, so
	// suffix <= keySuffix iff len(suffix) <= len(keySuffix).
	keySuffixLen := len(keySuffix)
	if hi-lo == 1 {
		start := 0
		if lo > 0 {
			start = int(suffixEnds[lo-1])
		}
		end := int(suffixEnds[lo])
		sLen := end - start
		var le bool
		if sLen <= 4 || keySuffixLen <= 4 {
			le = sLen <= keySuffixLen
		} else {
			le = bytes.Compare(suffixData[start+4:end], keySuffix[4:]) <= 0
		}
		if le {
			return lo
		}
		if lo == 0 {
			return 0
		}
		return lo - 1
	}

	var keyTail []byte
	if keySuffixLen > 4 {
		keyTail = keySuffix[4:]
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		start := 0
		if mid > 0 {
			start = int(suffixEnds[mid-1])
		}
		end := int(suffixEnds[mid])
		sLen := end - start
		var le bool
		if sLen <= 4 || keySuffixLen <= 4 {
			le = sLen <= keySuffixLen
		} else {
			le = bytes.Compare(suffixData[start+4:end], keyTail) <= 0
		}
		if le {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return 0
	}
	return lo - 1
}

// searchInternalRoute performs a 100% key-agnostic prefix-accelerated search
// over the packed suffix table in entry, returning the child page ID matching
// Node.SearchInternalChildID for any arbitrary byte key.
func searchInternalRoute(entry *pager.InternalRouteEntry, key []byte) uint64 {
	return entry.Children[searchInternalRouteIndex(entry, key)]
}

func (t *Tree) routeMappingID(pageID uint64) (uint64, bool) {
	if t.pageNamespace != 0 && pageID < t.pageNamespace+2 {
		return 0, false
	}
	if t.pageLimit != 0 && (pageID < 2 || pageID >= t.pageLimit) {
		return 0, false
	}
	mappingID := pageID
	if t.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	return mappingID, true
}

// descendCachedInternalRoutes walks consecutive cached internal nodes starting
// at (pageID, depth), following lazily swizzled same-pager child route pointers
// without re-hashing pager.internalRoutes on warm interior hops.
//
// Invariants:
//   - Bypasses swizzled/cached routes when verifyAlways == true.
//   - Preserves depth==0 HasFenceBounds rejection.
//   - Swizzles parent.ChildRoutes[idx] ONLY when parent and child reside in the
//     same local Pager instance (same routeEpoch domain), and validates
//     !child.IsInvalidated() && child.Epoch == owner.RouteEpoch() &&
//     child.PageID == expectedLocalID on every swizzled hop, clearing stale
//     links on failure.
//   - When advanced == true && !outOfBounds, nextPageID has already been checked
//     against the route cache and missed (typically a leaf page or an uncached
//     internal page), so callers can proceed directly to loading nextPageID.
func (t *Tree) descendCachedInternalRoutes(pageID uint64, key []byte, depth int, verifyAlways bool) (nextPageID uint64, nextDepth int, advanced bool, outOfBounds bool) {
	if t.pager == nil || verifyAlways {
		return pageID, depth, false, false
	}
	mappingID, ok := t.routeMappingID(pageID)
	if !ok {
		return pageID, depth, false, false
	}
	route, owner := t.pager.GetInternalRouteWithOwner(mappingID)
	if route == nil {
		return pageID, depth, false, false
	}
	if depth == 0 && route.HasFenceBounds {
		if len(route.FenceLow) > 0 && bytes.Compare(key, route.FenceLow) < 0 {
			return 0, depth, true, true
		}
		if len(route.FenceHigh) > 0 && bytes.Compare(key, route.FenceHigh) >= 0 {
			return 0, depth, true, true
		}
	}

	for depth < maxTraversalDepth {
		idx := searchInternalRouteIndex(route, key)
		childPageID := route.Children[idx]
		depth++

		childMappingID, childEligible := t.routeMappingID(childPageID)
		if !childEligible {
			return childPageID, depth, true, false
		}

		var child *pager.InternalRouteEntry
		if idx < len(route.ChildRoutes) {
			child = route.ChildRoutes[idx].Load()
		}
		if child != nil {
			expectedLocalID, sameOwner := t.pager.ResolveLocalRouteID(childMappingID, owner)
			if sameOwner && !child.IsInvalidated() && child.Epoch == owner.RouteEpoch() && child.PageID == expectedLocalID {
				route = child
				continue
			}
			route.ClearSwizzledChild(idx, child)
		}

		nextRoute, nextOwner := t.pager.GetInternalRouteWithOwner(childMappingID)
		if nextRoute == nil {
			return childPageID, depth, true, false
		}
		if nextOwner == owner && idx < len(route.ChildRoutes) {
			expectedLocalID, sameOwner := t.pager.ResolveLocalRouteID(childMappingID, owner)
			if sameOwner && nextRoute.PageID == expectedLocalID {
				route.SwizzleChild(idx, nextRoute, owner.RouteEpoch())
			}
		}
		route = nextRoute
		owner = nextOwner
	}
	return pageID, depth, true, false
}

func (t *Tree) lookupCachedInternalChild(pageID uint64, key []byte, depth int, verifyAlways bool) (childID uint64, hit bool, outOfBounds bool) {
	if t.pager == nil || verifyAlways {
		return 0, false, false
	}
	mappingID, ok := t.routeMappingID(pageID)
	if !ok {
		return 0, false, false
	}
	route := t.pager.GetInternalRoute(mappingID)
	if route == nil {
		return 0, false, false
	}
	if depth == 0 && route.HasFenceBounds {
		if len(route.FenceLow) > 0 && bytes.Compare(key, route.FenceLow) < 0 {
			return 0, true, true
		}
		if len(route.FenceHigh) > 0 && bytes.Compare(key, route.FenceHigh) >= 0 {
			return 0, true, true
		}
	}
	return searchInternalRoute(route, key), true, false
}

func (t *Tree) cacheInternalRouteAndSearch(pageID uint64, n *node.Node, key []byte, verifyAlways bool) (childID uint64, ok bool) {
	if t.pager == nil || verifyAlways {
		return 0, false
	}
	mappingID := pageID
	if t.primaryLocal {
		mappingID -= page.PrimaryBankNamespace
	}
	if !t.pager.ShouldCacheInternalRoute(mappingID) {
		return 0, false
	}
	route := buildInternalRouteEntry(mappingID, n)
	if route == nil {
		return 0, false
	}
	t.pager.PutInternalRoute(mappingID, route)
	return searchInternalRoute(route, key), true
}
