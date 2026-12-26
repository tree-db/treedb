package tree

import (
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

// SeekLTWithFixedScratch returns the greatest DATA entry in [start,end).
// Like SeekGE it includes tombstones, borrows the exact immutable tree and
// caller-admitted scratch, and reloads compact ancestor frames at boundaries.
// It creates no iterator, page cache, PRIMARY interpretation, or owning edge.
func (t *Tree) SeekLTWithFixedScratch(start, end, keyScratch, leafScratch []byte, scratch *OwnedSuccessorScratch, readLeaf func(page.LeafLogPtr, []byte) ([]byte, error)) (node.LeafEntry, bool, error) {
	if scratch == nil || cap(keyScratch) < page.PageSize || cap(leafScratch) < page.PageSize {
		return node.LeafEntry{}, false, node.ErrCorruptedNode
	}
	if start != nil && end != nil && compareTreeKey(start, end) >= 0 {
		return node.LeafEntry{}, false, nil
	}
	ref := page.PageChildRef(t.rootPageID)
	depth := 0
	rightmost := end == nil
	for {
		if depth >= maxTraversalDepth {
			return node.LeafEntry{}, false, node.ErrCorruptedNode
		}
		var n node.Node
		if err := t.loadReadRefInto(&n, ref, true, keyScratch, leafScratch, readLeaf, true); err != nil {
			return node.LeafEntry{}, false, err
		}
		switch n.Type() {
		case page.PageTypeInternal:
			if n.Count() == 0 {
				return node.LeafEntry{}, false, node.ErrCorruptedNode
			}
			if n.InternalLeafLogRefsEnabled() && n.HasInternalTwigMeta() {
				entry, found, beforeStart, err := t.seekDirtyTwigLT(&n, start, end, rightmost, keyScratch, leafScratch, readLeaf)
				if err != nil {
					return node.LeafEntry{}, false, err
				}
				if found {
					return entry, true, nil
				}
				if beforeStart {
					return node.LeafEntry{}, false, nil
				}
				break
			}
			index := n.Count() - 1
			if !rightmost {
				index, _ = n.SearchInternal(end)
			}
			child, err := n.GetInternalChildRef(index)
			if err != nil {
				return node.LeafEntry{}, false, err
			}
			// next is the number of children preceding the selected child.
			scratch.frames[depth] = successorFrame{ref: ref, next: index}
			depth++
			ref = child
			continue
		case page.PageTypeLeaf:
			index := n.Count()
			if !rightmost {
				var err error
				index, _, err = n.SearchLeaf(end)
				if err != nil {
					return node.LeafEntry{}, false, err
				}
			}
			if index > 0 {
				k, v, p, f, r, err := n.GetLeafEntryViewWithRevision(index - 1)
				if err != nil {
					return node.LeafEntry{}, false, err
				}
				if start != nil && compareTreeKey(k, start) < 0 {
					return node.LeafEntry{}, false, nil
				}
				return node.LeafEntry{Key: k, Value: v, ValuePtr: p, Flags: f, Revision: r}, true, nil
			}
		default:
			return node.LeafEntry{}, false, page.ErrInvalidPageType
		}
		advanced := false
		for depth > 0 {
			frame := &scratch.frames[depth-1]
			var parent node.Node
			if err := t.loadReadRefInto(&parent, frame.ref, true, keyScratch, leafScratch, readLeaf, true); err != nil {
				return node.LeafEntry{}, false, err
			}
			if parent.Type() != page.PageTypeInternal {
				return node.LeafEntry{}, false, node.ErrCorruptedNode
			}
			if frame.next > 0 {
				frame.next--
				var err error
				ref, err = parent.GetInternalChildRef(frame.next)
				if err != nil {
					return node.LeafEntry{}, false, err
				}
				rightmost, advanced = true, true
				break
			}
			depth--
		}
		if !advanced {
			return node.LeafEntry{}, false, nil
		}
	}
}

// seekDirtyTwigLT resolves the greatest entry < end (or the rightmost entry
// when rightmost) across a dirty height-1 twig's 5 sorted runs
// {run[3], run[2], run[1], run[0], base} with equal-key precedence
// run[3] > run[2] > run[1] > run[0] > base. Physical tombstones are returned
// directly and all leaf_vlog reads flow through loadReadRefInto(..., bounded=true).
func (t *Tree) seekDirtyTwigLT(
	twig *node.Node,
	start, end []byte,
	rightmost bool,
	keyScratch, leafScratch []byte,
	readLeaf func(page.LeafLogPtr, []byte) ([]byte, error),
) (node.LeafEntry, bool, bool, error) {
	if twig.Count() == 0 {
		return node.LeafEntry{}, false, false, node.ErrCorruptedNode
	}
	meta, err := t.loadTwigMetaView(twig.InternalTwigMetaPageID(), true, false)
	if err != nil {
		return node.LeafEntry{}, false, false, err
	}
	endChild := twig.Count() - 1
	if !rightmost {
		twig.SetFixedKeyScratch(keyScratch)
		endChild, _ = twig.SearchInternal(end)
	}

	var (
		hasBest   bool
		bestRef   page.ChildRef
		bestIdx   uint16
		bestKey   []byte
		bestStack [page.PageSize]byte
		leaf      node.Node
		loadedRef page.ChildRef
		hasLoaded bool
	)

	for r := node.TwigMetaRunCount - 1; r >= 0; r-- {
		nPages := meta.RunPages(r)
		if nPages == 0 {
			continue
		}
		pHi := nPages - 1
		if !rightmost {
			pHi = meta.FindLastPageAtOrBeforeChild(r, endChild)
		}
		for p := pHi; p >= 0; p-- {
			candRef := page.LeafLogChildRef(meta.Desc(r, p).Ptr)
			leaf = node.Node{}
			if err := t.loadReadRefInto(&leaf, candRef, true, keyScratch, leafScratch, readLeaf, true); err != nil {
				return node.LeafEntry{}, false, false, err
			}
			loadedRef, hasLoaded = candRef, true
			if leaf.Count() == 0 {
				continue
			}
			idx := leaf.Count()
			if !rightmost {
				var sErr error
				idx, _, sErr = leaf.SearchLeaf(end)
				if sErr != nil {
					return node.LeafEntry{}, false, false, sErr
				}
			}
			if idx > 0 {
				k, _, _, _, _, gErr := leaf.GetLeafEntryViewWithRevision(idx - 1)
				if gErr != nil {
					return node.LeafEntry{}, false, false, gErr
				}
				if !hasBest || compareTreeKey(k, bestKey) > 0 {
					if len(k) > len(bestStack) {
						return node.LeafEntry{}, false, false, node.ErrCorruptedNode
					}
					hasBest = true
					bestRef = candRef
					bestIdx = idx - 1
					bestKey = append(bestStack[:0], k...)
				}
				break
			}
		}
	}

	for c := int(endChild); c >= 0; c-- {
		childRef, err := twig.GetInternalChildRef(uint16(c))
		if err != nil {
			return node.LeafEntry{}, false, false, err
		}
		leaf = node.Node{}
		if err := t.loadReadRefInto(&leaf, childRef, true, keyScratch, leafScratch, readLeaf, true); err != nil {
			return node.LeafEntry{}, false, false, err
		}
		loadedRef, hasLoaded = childRef, true
		if leaf.Count() == 0 {
			continue
		}
		idx := leaf.Count()
		if !rightmost {
			var sErr error
			idx, _, sErr = leaf.SearchLeaf(end)
			if sErr != nil {
				return node.LeafEntry{}, false, false, sErr
			}
		}
		if idx > 0 {
			k, _, _, _, _, gErr := leaf.GetLeafEntryViewWithRevision(idx - 1)
			if gErr != nil {
				return node.LeafEntry{}, false, false, gErr
			}
			if !hasBest || compareTreeKey(k, bestKey) > 0 {
				if len(k) > len(bestStack) {
					return node.LeafEntry{}, false, false, node.ErrCorruptedNode
				}
				hasBest = true
				bestRef = childRef
				bestIdx = idx - 1
				bestKey = append(bestStack[:0], k...)
			}
			break
		}
	}

	if !hasBest {
		return node.LeafEntry{}, false, false, nil
	}
	if start != nil && compareTreeKey(bestKey, start) < 0 {
		return node.LeafEntry{}, false, true, nil
	}
	if !hasLoaded || loadedRef != bestRef {
		leaf = node.Node{}
		if err := t.loadReadRefInto(&leaf, bestRef, true, keyScratch, leafScratch, readLeaf, true); err != nil {
			return node.LeafEntry{}, false, false, err
		}
	}
	k, v, p, f, rev, err := leaf.GetLeafEntryViewWithRevision(bestIdx)
	if err != nil {
		return node.LeafEntry{}, false, false, err
	}
	return node.LeafEntry{Key: k, Value: v, ValuePtr: p, Flags: f, Revision: rev}, true, false, nil
}
