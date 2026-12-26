package tree

import (
	"bytes"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/prefetch"
)

const (
	amacMinKeys   = 4
	amacWindow    = 16
	amacChunkSize = 256
)

// amacDisabledForTest disables AMAC paths in tests and paired scalar-vs-AMAC
// benchmarks without altering pager checksum verification behavior.
var amacDisabledForTest bool

type amacState uint8

const (
	amacStateEmpty amacState = iota
	amacStateInternalRoute
	amacStateLeaf
	amacStateEmit
	amacStateFallback
)

type amacCursor struct {
	state      amacState
	found      bool
	hasLeafRef bool
	keyIdx     int
	depth      int
	key        []byte
	route      *pager.InternalRouteEntry
	owner      *pager.Pager
	pageID     uint64
	mappingID  uint64
	leafData   []byte
	val        []byte
	leafRef    page.ChildRef
}

func amacPrefetchRoute(r *pager.InternalRouteEntry) {
	prefetch.T0(unsafe.Pointer(r))
	if len(r.KeyPrefixes) > 0 {
		prefetch.T0(unsafe.Pointer(&r.KeyPrefixes[0]))
		if len(r.KeyPrefixes) > 16 {
			prefetch.T0(unsafe.Pointer(&r.KeyPrefixes[16]))
		}
	}
	if len(r.SuffixData) > 0 {
		prefetch.T0(unsafe.Pointer(&r.SuffixData[0]))
	}
}

func amacPrefetchPageHead(data []byte) {
	n := len(data)
	if n == 0 {
		return
	}
	p := unsafe.Pointer(&data[0])
	// Prefetch 4 bounded cache lines (header, entry directory, and upper half
	// of builder-packed leaf payloads) to avoid saturating L1 fill buffers
	// across 16 concurrent AMAC cursors while keeping SIMD SearchLeaf hot.
	prefetch.T0(p)
	if n > 64 {
		prefetch.T0(unsafe.Add(p, 64))
	}
	if n > 2048 {
		prefetch.T0(unsafe.Add(p, 2048))
	}
	if n > 3072 {
		prefetch.T0(unsafe.Add(p, 3072))
	}
}

func amacPrefetchNextGroup(t *Tree, scratch *getManyScratch, nextIdx int) {
	if nextIdx >= len(scratch.groups) {
		return
	}
	ng := &scratch.groups[nextIdx]
	prefetch.T0(unsafe.Pointer(ng))
	if ng.first >= 0 && ng.first < len(scratch.probes) {
		pr := &scratch.probes[ng.first]
		prefetch.T0(unsafe.Pointer(pr))
		if len(pr.key) > 0 {
			prefetch.T0(unsafe.Pointer(&pr.key[0]))
		}
	}
	if ng.ref.Kind == page.ChildRefPage && t.pager != nil {
		if mappingID, ok := t.routeMappingID(ng.ref.Page); ok {
			if data, err := t.pager.Get(mappingID); err == nil {
				amacPrefetchPageHead(data)
			}
		}
	}
}

func (t *Tree) amacRootRoute() (*pager.InternalRouteEntry, *pager.Pager) {
	if t.pager == nil {
		return nil, nil
	}
	mappingID, ok := t.routeMappingID(t.rootPageID)
	if !ok {
		return nil, nil
	}
	return t.pager.GetInternalRouteWithOwner(mappingID)
}

func (t *Tree) amacInitCursor(c *amacCursor, keyIdx int, key []byte, rootRoute *pager.InternalRouteEntry, rootOwner *pager.Pager, leafDepth *int) {
	c.keyIdx = keyIdx
	c.key = key
	c.found = false
	c.hasLeafRef = false
	c.val = nil
	c.leafData = nil
	if t.pointDefinitelyAbsent(key) {
		c.state = amacStateEmit
		return
	}
	if rootRoute.HasFenceBounds {
		if (len(rootRoute.FenceLow) > 0 && bytes.Compare(key, rootRoute.FenceLow) < 0) ||
			(len(rootRoute.FenceHigh) > 0 && bytes.Compare(key, rootRoute.FenceHigh) >= 0) {
			c.state = amacStateEmit
			return
		}
	}
	c.state = amacStateInternalRoute
	c.depth = 0
	c.route = rootRoute
	c.owner = rootOwner
	// rootRoute is shared across all 16 cursors and stays L1d-hot; advance past
	// root immediately so the cursor launches its first memory prefetch right away.
	t.amacStepInternal(c, leafDepth)
}

// amacStepInternal advances a cursor one internal-route hop and issues a
// hardware prefetch for the next internal route or target mmap page.
func (t *Tree) amacStepInternal(c *amacCursor, leafDepth *int) {
	if c.depth >= maxTraversalDepth {
		c.state = amacStateFallback
		return
	}
	idx := searchInternalRouteIndex(c.route, c.key)
	childPageID := c.route.Children[idx]
	c.depth++
	if c.depth >= maxTraversalDepth {
		c.state = amacStateFallback
		return
	}

	childMappingID, childEligible := t.routeMappingID(childPageID)
	if !childEligible {
		c.state = amacStateFallback
		return
	}

	var child *pager.InternalRouteEntry
	if idx < len(c.route.ChildRoutes) {
		child = c.route.ChildRoutes[idx].Load()
	}
	if child != nil {
		expectedLocalID, sameOwner := t.pager.ResolveLocalRouteID(childMappingID, c.owner)
		if sameOwner && !child.IsInvalidated() && child.Epoch == c.owner.RouteEpoch() && child.PageID == expectedLocalID {
			c.route = child
			amacPrefetchRoute(child)
			return
		}
		c.route.ClearSwizzledChild(idx, child)
	}

	// Skip the internal-route cache probe when we already observed PageTypeLeaf
	// at this tree depth and no swizzled child route is present.
	if *leafDepth <= 0 || c.depth != *leafDepth {
		nextRoute, nextOwner := t.pager.GetInternalRouteWithOwner(childMappingID)
		if nextRoute != nil {
			if nextOwner == c.owner && idx < len(c.route.ChildRoutes) {
				expectedLocalID, sameOwner := t.pager.ResolveLocalRouteID(childMappingID, c.owner)
				if sameOwner && nextRoute.PageID == expectedLocalID {
					c.route.SwizzleChild(idx, nextRoute, c.owner.RouteEpoch())
				}
			}
			c.route = nextRoute
			c.owner = nextOwner
			amacPrefetchRoute(nextRoute)
			return
		}
	}

	data, err := t.pager.Get(childMappingID)
	if err != nil {
		c.state = amacStateFallback
		return
	}
	c.pageID = childPageID
	c.mappingID = childMappingID
	c.leafData = data
	c.state = amacStateLeaf
	amacPrefetchPageHead(data)
}

// amacStepLeaf probes an mmap page (typically a PageTypeLeaf, or an uncached /
// leaf-log-ref PageTypeInternal) whose header, directory, and upper payload
// lines were prefetched on the previous pass.
func (t *Tree) amacStepLeaf(c *amacCursor, leafGroupOnly bool, leafDepth *int) {
	if len(c.leafData) < page.PageHeaderSize {
		c.state = amacStateFallback
		return
	}
	if t.pageNamespace != 0 && page.DecodeHeader(c.leafData).PageID != c.pageID {
		c.state = amacStateFallback
		return
	}
	var n node.Node
	node.InitFreshNodeView(&n, c.leafData)
	if !t.pager.IsVerified(c.mappingID) {
		if !n.VerifyChecksum() {
			c.state = amacStateFallback
			return
		}
		t.pager.MarkVerified(c.mappingID)
	}

	switch n.Type() {
	case page.PageTypeLeaf:
		if *leafDepth < 0 {
			*leafDepth = c.depth
		}
		if leafGroupOnly {
			// Signal non-groupable leaf page for the >=64 leaf-group caller.
			c.hasLeafRef = false
			c.state = amacStateFallback
			return
		}
		idx, found, err := n.SearchLeaf(c.key)
		if err != nil {
			c.state = amacStateFallback
			return
		}
		if !found {
			c.found = false
			c.val = nil
			c.state = amacStateEmit
			return
		}
		val, _, flags, err := n.GetLeafValueView(idx)
		if err != nil {
			c.state = amacStateFallback
			return
		}
		if flags&node.FlagTombstone != 0 {
			c.found = false
			c.val = nil
			c.state = amacStateEmit
			return
		}
		if flags&node.FlagPointer != 0 {
			c.state = amacStateFallback
			return
		}
		c.found = true
		if val == nil {
			c.val = treeGetManyEmptyValue
		} else {
			c.val = val
			if len(val) > 0 {
				prefetch.T0(unsafe.Pointer(&val[0]))
				if len(val) > 64 {
					prefetch.T0(unsafe.Pointer(&val[64]))
				}
			}
		}
		c.state = amacStateEmit

	case page.PageTypeInternal:
		if *leafDepth == c.depth {
			*leafDepth = -1
		}
		if c.depth >= maxTraversalDepth {
			c.state = amacStateFallback
			return
		}
		if n.InternalLeafLogRefsEnabled() {
			if n.HasInternalTwigMeta() {
				c.hasLeafRef = false
				c.state = amacStateFallback
				return
			}
			childRef, _, err := n.SearchInternalChildRef(c.key)
			if err != nil {
				c.state = amacStateFallback
				return
			}
			c.depth++
			if c.depth >= maxTraversalDepth {
				c.state = amacStateFallback
				return
			}
			if childRef.Kind == page.ChildRefLeafLog {
				c.leafRef = childRef
				c.hasLeafRef = true
				if leafGroupOnly {
					c.state = amacStateEmit
				} else {
					c.state = amacStateFallback
				}
				return
			}
			childMappingID, ok := t.routeMappingID(childRef.Page)
			if !ok {
				c.state = amacStateFallback
				return
			}
			data, err := t.pager.Get(childMappingID)
			if err != nil {
				c.state = amacStateFallback
				return
			}
			c.pageID = childRef.Page
			c.mappingID = childMappingID
			c.leafData = data
			amacPrefetchPageHead(data)
			return
		}
		// Uncached ordinary internal page: admit to route cache if eligible,
		// otherwise search directly and prefetch the next mmap page.
		if t.pager.ShouldCacheInternalRoute(c.mappingID) {
			if built := buildInternalRouteEntry(c.mappingID, &n); built != nil {
				t.pager.PutInternalRoute(c.mappingID, built)
				if cached, owner := t.pager.GetInternalRouteWithOwner(c.mappingID); cached != nil {
					c.route = cached
					c.owner = owner
					c.state = amacStateInternalRoute
					t.amacStepInternal(c, leafDepth)
					return
				}
			}
		}
		childID, _, err := n.SearchInternalChildID(c.key)
		if err != nil {
			c.state = amacStateFallback
			return
		}
		c.depth++
		if c.depth >= maxTraversalDepth {
			c.state = amacStateFallback
			return
		}
		childMappingID, ok := t.routeMappingID(childID)
		if !ok {
			c.state = amacStateFallback
			return
		}
		if *leafDepth <= 0 || c.depth != *leafDepth {
			if nextRoute, nextOwner := t.pager.GetInternalRouteWithOwner(childMappingID); nextRoute != nil {
				c.route = nextRoute
				c.owner = nextOwner
				c.state = amacStateInternalRoute
				amacPrefetchRoute(nextRoute)
				return
			}
		}
		data, err := t.pager.Get(childMappingID)
		if err != nil {
			c.state = amacStateFallback
			return
		}
		c.pageID = childID
		c.mappingID = childMappingID
		c.leafData = data
		amacPrefetchPageHead(data)

	default:
		c.state = amacStateFallback
	}
}

// visitResolvedLeafLogRef loads a resolved ChildRefLeafLog leaf page and
// invokes fn while guaranteeing leaf-view leases and scratch buffers are
// released before fn runs and on every error path.
func (t *Tree) visitResolvedLeafLogRef(key []byte, outIndex int, ref page.ChildRef, fn GetManyViewFunc, verifyAlways bool, pointerScratch **leafRefPageScratch, leafValScratch *[]byte) error {
	var n node.Node
	lease, err := t.loadLeafNodeForGetMany(&n, ref, verifyAlways)
	if err != nil {
		lease.Release()
		return err
	}
	idx, found, err := n.SearchLeaf(key)
	if err != nil {
		lease.Release()
		return err
	}
	if !found {
		lease.Release()
		return fn(outIndex, key, nil, false)
	}
	val, ptr, flags, err := n.GetLeafValueView(idx)
	if err != nil {
		lease.Release()
		return err
	}
	if flags&node.FlagTombstone != 0 {
		lease.Release()
		return fn(outIndex, key, nil, false)
	}
	if flags&node.FlagPointer != 0 {
		val, err = t.pointerValueViewForKey(key, ptr, pointerScratch)
		lease.Release()
		if err != nil {
			return err
		}
		if len(val) == 0 {
			val = treeGetManyEmptyValue
		}
		return fn(outIndex, key, val, true)
	}
	if len(val) == 0 {
		lease.Release()
		return fn(outIndex, key, treeGetManyEmptyValue, true)
	}
	buf := append((*leafValScratch)[:0], val...)
	lease.Release()
	err = fn(outIndex, key, buf, true)
	if cap(buf) <= 1<<20 {
		*leafValScratch = buf[:0]
	} else {
		*leafValScratch = nil
	}
	return err
}

func (t *Tree) appendResolvedLeafLogRef(key []byte, out [][]byte, outIndex int, arena []byte, ref page.ChildRef, verifyAlways bool) ([]byte, error) {
	var n node.Node
	lease, err := t.loadLeafNodeForGetMany(&n, ref, verifyAlways)
	if err != nil {
		lease.Release()
		return arena, err
	}
	arena, err = t.appendLeafValueFromNode(&n, key, out, outIndex, arena)
	lease.Release()
	return arena, err
}

// getManyViewAMAC resolves keys[start:] using a 16-cursor stack-allocated AMAC
// rolling window in 256-key chunks.
//
// Return contract:
//   - handled == true: ALL keys[start:] were processed (or an error occurred
//     after starting); caller MUST return err directly without re-running fallback.
//   - handled == false: ZERO keys were touched; caller falls through to scalar.
func (t *Tree) getManyViewAMAC(keys [][]byte, start int, fn GetManyViewFunc, statShard *treeGetManyStatStripe) (handled bool, err error) {
	if amacDisabledForTest || t.pager == nil || t.pager.VerifyOnRead() || len(keys)-start < amacMinKeys {
		return false, nil
	}
	var pointerScratch *leafRefPageScratch
	var leafValScratch []byte

	rootRoute, rootOwner := t.amacRootRoute()
	if rootRoute == nil {
		// Warm root route on keys[start] via exact scalar path.
		if err := t.visitPointView(keys[start], start, fn, false, &pointerScratch, &leafValScratch); err != nil {
			if pointerScratch != nil {
				putLeafRefPageScratch(pointerScratch)
			}
			return true, err
		}
		start++
		verifyNow := t.pager.VerifyOnRead()
		rootRoute, rootOwner = t.amacRootRoute()
		if verifyNow || rootRoute == nil || len(keys)-start < amacMinKeys {
			for i := start; i < len(keys); i++ {
				if err := t.visitPointView(keys[i], i, fn, t.pager.VerifyOnRead(), &pointerScratch, &leafValScratch); err != nil {
					if pointerScratch != nil {
						putLeafRefPageScratch(pointerScratch)
					}
					return true, err
				}
			}
			if pointerScratch != nil {
				putLeafRefPageScratch(pointerScratch)
			}
			return true, nil
		}
	}

	statShard.amacCallsTotal.Add(1)
	var cursors [amacWindow]amacCursor
	leafDepth := -1

	for chunkStart := start; chunkStart < len(keys); chunkStart += amacChunkSize {
		if t.pager.VerifyOnRead() {
			for i := chunkStart; i < len(keys); i++ {
				if err := t.visitPointView(keys[i], i, fn, t.pager != nil && t.pager.VerifyOnRead(), &pointerScratch, &leafValScratch); err != nil {
					if pointerScratch != nil {
						putLeafRefPageScratch(pointerScratch)
					}
					return true, err
				}
			}
			if pointerScratch != nil {
				putLeafRefPageScratch(pointerScratch)
			}
			return true, nil
		}

		chunkEnd := chunkStart + amacChunkSize
		if chunkEnd > len(keys) {
			chunkEnd = len(keys)
		}
		// Refresh rootRoute if invalidated across chunks.
		if rootRoute.IsInvalidated() || rootRoute.Epoch != rootOwner.RouteEpoch() {
			rootRoute, rootOwner = t.amacRootRoute()
			if rootRoute == nil {
				for i := chunkStart; i < len(keys); i++ {
					if err := t.visitPointView(keys[i], i, fn, t.pager.VerifyOnRead(), &pointerScratch, &leafValScratch); err != nil {
						if pointerScratch != nil {
							putLeafRefPageScratch(pointerScratch)
						}
						return true, err
					}
				}
				if pointerScratch != nil {
					putLeafRefPageScratch(pointerScratch)
				}
				return true, nil
			}
		}

		nextKey := chunkStart
		active := 0
		verifyTriggered := false
		for w := 0; w < amacWindow && nextKey < chunkEnd; w++ {
			if t.pager.VerifyOnRead() {
				verifyTriggered = true
				break
			}
			t.amacInitCursor(&cursors[w], nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
			nextKey++
			active++
		}
		for w := active; w < amacWindow; w++ {
			cursors[w].state = amacStateEmpty
		}

		for active > 0 {
			for w := 0; w < amacWindow; w++ {
				c := &cursors[w]
				switch c.state {
				case amacStateEmpty:
					continue
				case amacStateInternalRoute:
					if verifyTriggered {
						c.hasLeafRef = false
						c.state = amacStateFallback
						continue
					}
					t.amacStepInternal(c, &leafDepth)
				case amacStateLeaf:
					if verifyTriggered {
						c.hasLeafRef = false
						c.state = amacStateFallback
						continue
					}
					t.amacStepLeaf(c, false, &leafDepth)
				case amacStateEmit:
					if verifyTriggered {
						c.hasLeafRef = false
						c.state = amacStateFallback
						continue
					}
					err := fn(c.keyIdx, c.key, c.val, c.found)
					if err != nil {
						if pointerScratch != nil {
							putLeafRefPageScratch(pointerScratch)
						}
						return true, err
					}
					if !verifyTriggered && t.pager.VerifyOnRead() {
						verifyTriggered = true
					}
					if !verifyTriggered && nextKey < chunkEnd {
						t.amacInitCursor(c, nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
						nextKey++
					} else {
						c.state = amacStateEmpty
						active--
					}
				case amacStateFallback:
					var err error
					verifyNow := t.pager != nil && t.pager.VerifyOnRead()
					if c.hasLeafRef && !verifyNow {
						err = t.visitResolvedLeafLogRef(c.key, c.keyIdx, c.leafRef, fn, false, &pointerScratch, &leafValScratch)
					} else {
						err = t.visitPointView(c.key, c.keyIdx, fn, verifyNow, &pointerScratch, &leafValScratch)
					}
					if err != nil {
						if pointerScratch != nil {
							putLeafRefPageScratch(pointerScratch)
						}
						return true, err
					}
					if !verifyTriggered && t.pager.VerifyOnRead() {
						verifyTriggered = true
					}
					if !verifyTriggered && nextKey < chunkEnd {
						t.amacInitCursor(c, nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
						nextKey++
					} else {
						c.state = amacStateEmpty
						active--
					}
				}
			}
		}

		if verifyTriggered {
			for i := nextKey; i < len(keys); i++ {
				if err := t.visitPointView(keys[i], i, fn, t.pager != nil && t.pager.VerifyOnRead(), &pointerScratch, &leafValScratch); err != nil {
					if pointerScratch != nil {
						putLeafRefPageScratch(pointerScratch)
					}
					return true, err
				}
			}
			if pointerScratch != nil {
				putLeafRefPageScratch(pointerScratch)
			}
			return true, nil
		}
	}

	if pointerScratch != nil {
		putLeafRefPageScratch(pointerScratch)
	}
	return true, nil
}

// getManyAppendAMAC resolves keys[start:] into out/arena using a 16-cursor
// stack-allocated AMAC rolling window in 256-key chunks.
//
// Return contract:
//   - handled == true: ALL keys[start:] were processed (or an error occurred
//     after starting); caller MUST return (arena, err) directly.
//   - handled == false: ZERO keys were touched; caller falls through to scalar.
func (t *Tree) getManyAppendAMAC(keys [][]byte, out [][]byte, arena []byte, start int, statShard *treeGetManyStatStripe) ([]byte, bool, error) {
	if amacDisabledForTest || t.pager == nil || t.pager.VerifyOnRead() || len(keys)-start < amacMinKeys {
		return arena, false, nil
	}
	rootRoute, rootOwner := t.amacRootRoute()
	if rootRoute == nil {
		var err error
		arena, err = t.appendPointValue(keys[start], out, start, arena, false)
		if err != nil {
			return arena, true, err
		}
		start++
		verifyNow := t.pager.VerifyOnRead()
		rootRoute, rootOwner = t.amacRootRoute()
		if verifyNow || rootRoute == nil || len(keys)-start < amacMinKeys {
			arena, err = t.getManyAppendFallbackFrom(keys, out, arena, start, t.pager.VerifyOnRead())
			return arena, true, err
		}
	}

	statShard.amacCallsTotal.Add(1)
	var cursors [amacWindow]amacCursor
	leafDepth := -1

	for chunkStart := start; chunkStart < len(keys); chunkStart += amacChunkSize {
		if t.pager.VerifyOnRead() {
			for i := chunkStart; i < len(keys); i++ {
				var err error
				arena, err = t.appendPointValue(keys[i], out, i, arena, t.pager != nil && t.pager.VerifyOnRead())
				if err != nil {
					return arena, true, err
				}
			}
			return arena, true, nil
		}

		chunkEnd := chunkStart + amacChunkSize
		if chunkEnd > len(keys) {
			chunkEnd = len(keys)
		}
		if rootRoute.IsInvalidated() || rootRoute.Epoch != rootOwner.RouteEpoch() {
			rootRoute, rootOwner = t.amacRootRoute()
			if rootRoute == nil {
				var err error
				arena, err = t.getManyAppendFallbackFrom(keys, out, arena, chunkStart, t.pager.VerifyOnRead())
				return arena, true, err
			}
		}

		nextKey := chunkStart
		active := 0
		verifyTriggered := false
		for w := 0; w < amacWindow && nextKey < chunkEnd; w++ {
			if t.pager.VerifyOnRead() {
				verifyTriggered = true
				break
			}
			t.amacInitCursor(&cursors[w], nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
			nextKey++
			active++
		}
		for w := active; w < amacWindow; w++ {
			cursors[w].state = amacStateEmpty
		}

		for active > 0 {
			for w := 0; w < amacWindow; w++ {
				c := &cursors[w]
				switch c.state {
				case amacStateEmpty:
					continue
				case amacStateInternalRoute:
					if verifyTriggered {
						c.hasLeafRef = false
						c.state = amacStateFallback
						continue
					}
					t.amacStepInternal(c, &leafDepth)
				case amacStateLeaf:
					if verifyTriggered {
						c.hasLeafRef = false
						c.state = amacStateFallback
						continue
					}
					t.amacStepLeaf(c, false, &leafDepth)
				case amacStateEmit:
					if verifyTriggered {
						c.hasLeafRef = false
						c.state = amacStateFallback
						continue
					}
					if !c.found {
						out[c.keyIdx] = nil
					} else if len(c.val) == 0 {
						recordTreeGetAppendInline(0)
						out[c.keyIdx] = treeGetManyEmptyValue
					} else {
						recordTreeGetAppendInline(len(c.val))
						s := len(arena)
						arena = append(arena, c.val...)
						out[c.keyIdx] = arena[s:len(arena):len(arena)]
					}
					if !verifyTriggered && t.pager.VerifyOnRead() {
						verifyTriggered = true
					}
					if !verifyTriggered && nextKey < chunkEnd {
						t.amacInitCursor(c, nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
						nextKey++
					} else {
						c.state = amacStateEmpty
						active--
					}
				case amacStateFallback:
					var err error
					verifyNow := t.pager != nil && t.pager.VerifyOnRead()
					if c.hasLeafRef && !verifyNow {
						arena, err = t.appendResolvedLeafLogRef(c.key, out, c.keyIdx, arena, c.leafRef, false)
					} else {
						arena, err = t.appendPointValue(c.key, out, c.keyIdx, arena, verifyNow)
					}
					if err != nil {
						return arena, true, err
					}
					if !verifyTriggered && t.pager.VerifyOnRead() {
						verifyTriggered = true
					}
					if !verifyTriggered && nextKey < chunkEnd {
						t.amacInitCursor(c, nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
						nextKey++
					} else {
						c.state = amacStateEmpty
						active--
					}
				}
			}
		}

		if verifyTriggered {
			for i := nextKey; i < len(keys); i++ {
				var err error
				arena, err = t.appendPointValue(keys[i], out, i, arena, t.pager != nil && t.pager.VerifyOnRead())
				if err != nil {
					return arena, true, err
				}
			}
			return arena, true, nil
		}
	}

	return arena, true, nil
}

// amacPopulateLeafGroups uses 16-cursor AMAC descent to resolve ChildRefLeafLog
// leaf references for keys[start:] into scratch.groups. Returns nonGroupable=true
// if any key resolves to an ordinary non-groupable PageTypeLeaf.
func (t *Tree) amacPopulateLeafGroups(
	keys [][]byte,
	start int,
	scratch *getManyScratch,
	out [][]byte,
	markPresent bool,
	verifyAlways bool,
	statShard *treeGetManyStatStripe,
) (nonGroupable bool, usedAMAC bool, err error) {
	if amacDisabledForTest || verifyAlways || t.pager == nil || t.pager.VerifyOnRead() || len(keys)-start < amacMinKeys {
		return false, false, nil
	}
	rootRoute, rootOwner := t.amacRootRoute()
	if rootRoute == nil {
		return false, false, nil
	}

	statShard.amacCallsTotal.Add(1)
	var cursors [amacWindow]amacCursor
	leafDepth := -1

	populateScalarFrom := func(from int) (bool, error) {
		for i := from; i < len(keys); i++ {
			ref, groupable, fErr := t.findLeafRefForGetMany(keys[i], t.pager != nil && t.pager.VerifyOnRead())
			if fErr == ErrKeyNotFound {
				if out != nil {
					out[i] = nil
				}
				continue
			}
			if fErr != nil {
				return false, fErr
			}
			if !groupable {
				return true, nil
			}
			groupIdx := scratch.getOrAddGroup(ref)
			probeIdx := len(scratch.probes)
			scratch.probes = append(scratch.probes, getManyLeafProbe{
				key:      keys[i],
				outIndex: i,
				next:     scratch.groups[groupIdx].first,
			})
			scratch.groups[groupIdx].first = probeIdx
			scratch.groups[groupIdx].count++
			if markPresent {
				scratch.present[i] = true
			}
		}
		return false, nil
	}

	for chunkStart := start; chunkStart < len(keys); chunkStart += amacChunkSize {
		if t.pager.VerifyOnRead() {
			ng, fErr := populateScalarFrom(chunkStart)
			return ng, true, fErr
		}
		chunkEnd := chunkStart + amacChunkSize
		if chunkEnd > len(keys) {
			chunkEnd = len(keys)
		}
		if rootRoute.IsInvalidated() || rootRoute.Epoch != rootOwner.RouteEpoch() {
			rootRoute, rootOwner = t.amacRootRoute()
			if rootRoute == nil {
				ng, fErr := populateScalarFrom(chunkStart)
				return ng, true, fErr
			}
		}

		nextKey := chunkStart
		active := 0
		verifyTriggered := false
		for w := 0; w < amacWindow && nextKey < chunkEnd; w++ {
			if t.pager.VerifyOnRead() {
				verifyTriggered = true
				break
			}
			t.amacInitCursor(&cursors[w], nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
			nextKey++
			active++
		}
		for w := active; w < amacWindow; w++ {
			cursors[w].state = amacStateEmpty
		}

		for active > 0 {
			for w := 0; w < amacWindow; w++ {
				c := &cursors[w]
				switch c.state {
				case amacStateEmpty:
					continue
				case amacStateInternalRoute:
					if verifyTriggered {
						c.state = amacStateFallback
						continue
					}
					t.amacStepInternal(c, &leafDepth)
				case amacStateLeaf:
					if verifyTriggered {
						c.state = amacStateFallback
						continue
					}
					t.amacStepLeaf(c, true, &leafDepth)
				case amacStateEmit:
					if verifyTriggered {
						c.state = amacStateFallback
						continue
					}
					if c.hasLeafRef {
						groupIdx := scratch.getOrAddGroup(c.leafRef)
						probeIdx := len(scratch.probes)
						scratch.probes = append(scratch.probes, getManyLeafProbe{
							key:      c.key,
							outIndex: c.keyIdx,
							next:     scratch.groups[groupIdx].first,
						})
						scratch.groups[groupIdx].first = probeIdx
						scratch.groups[groupIdx].count++
						if markPresent {
							scratch.present[c.keyIdx] = true
						}
					} else if out != nil {
						out[c.keyIdx] = nil
					}
					if !verifyTriggered && t.pager.VerifyOnRead() {
						verifyTriggered = true
					}
					if !verifyTriggered && nextKey < chunkEnd {
						t.amacInitCursor(c, nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
						nextKey++
					} else {
						c.state = amacStateEmpty
						active--
					}
				case amacStateFallback:
					ref, groupable, fErr := t.findLeafRefForGetMany(c.key, t.pager != nil && t.pager.VerifyOnRead())
					if fErr == ErrKeyNotFound {
						if out != nil {
							out[c.keyIdx] = nil
						}
					} else if fErr != nil {
						return false, true, fErr
					} else if !groupable {
						return true, true, nil
					} else {
						groupIdx := scratch.getOrAddGroup(ref)
						probeIdx := len(scratch.probes)
						scratch.probes = append(scratch.probes, getManyLeafProbe{
							key:      c.key,
							outIndex: c.keyIdx,
							next:     scratch.groups[groupIdx].first,
						})
						scratch.groups[groupIdx].first = probeIdx
						scratch.groups[groupIdx].count++
						if markPresent {
							scratch.present[c.keyIdx] = true
						}
					}
					if !verifyTriggered && t.pager.VerifyOnRead() {
						verifyTriggered = true
					}
					if !verifyTriggered && nextKey < chunkEnd {
						t.amacInitCursor(c, nextKey, keys[nextKey], rootRoute, rootOwner, &leafDepth)
						nextKey++
					} else {
						c.state = amacStateEmpty
						active--
					}
				}
			}
		}

		if verifyTriggered {
			ng, fErr := populateScalarFrom(nextKey)
			return ng, true, fErr
		}
	}
	return false, true, nil
}
