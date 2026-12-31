package tree

import (
	"errors"
	"sort"
	"sync"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

const (
	walkPagesScratchPoolMaxItems               = 32
	walkPagesScratchPoolMaxVisitedLen          = 65536
	walkPagesScratchPoolMaxTotalVisitedEntries = 262144
	walkPagesScratchPoolMaxStackCap            = 4096
	walkPagesScratchPoolInitVisitedCap         = 128
	walkPagesScratchPoolInitStackCap           = 128
	walkPagesScratchPoolUnderuseMinHighWater   = 1024
	walkPagesScratchPoolUnderuseStreak         = 4
)

type walkPagesScratch struct {
	visited             map[uint64]struct{}
	stack               []uint64
	visitedHighWater    int
	visitedUnderuseRuns int
}

// walkPagesScratchFreelist is a process-wide, GC-surviving, count- and
// entry-bounded strong freelist of WalkPages traversal scratch reused across
// non-leaf (*Tree).WalkPages calls.
type walkPagesScratchFreelist struct {
	mu                  sync.Mutex
	items               []*walkPagesScratch
	totalVisitedEntries int
}

var walkPagesScratchPool walkPagesScratchFreelist

func (p *walkPagesScratchFreelist) get() *walkPagesScratch {
	p.mu.Lock()
	if len(p.items) > 0 {
		idx := len(p.items) - 1
		item := p.items[idx]
		p.items[idx] = nil
		p.items = p.items[:idx]
		p.totalVisitedEntries -= item.visitedHighWater
		if p.totalVisitedEntries < 0 {
			p.totalVisitedEntries = 0
		}
		p.mu.Unlock()
		if item.stack == nil {
			item.stack = make([]uint64, 0, walkPagesScratchPoolInitStackCap)
		}
		return item
	}
	p.mu.Unlock()
	return &walkPagesScratch{
		visited:          make(map[uint64]struct{}, walkPagesScratchPoolInitVisitedCap),
		stack:            make([]uint64, 0, walkPagesScratchPoolInitStackCap),
		visitedHighWater: walkPagesScratchPoolInitVisitedCap,
	}
}

func (p *walkPagesScratchFreelist) put(s *walkPagesScratch) bool {
	if s == nil || s.visited == nil {
		return false
	}
	used := len(s.visited)
	hw := s.visitedHighWater
	if used > hw {
		hw = used
	}
	if hw <= 0 || hw > walkPagesScratchPoolMaxVisitedLen {
		return false
	}
	if hw >= walkPagesScratchPoolUnderuseMinHighWater && used*4 < hw {
		s.visitedUnderuseRuns++
		if s.visitedUnderuseRuns >= walkPagesScratchPoolUnderuseStreak {
			return false
		}
	} else {
		s.visitedUnderuseRuns = 0
	}

	if cap(s.stack) > walkPagesScratchPoolMaxStackCap {
		s.stack = nil
	} else {
		s.stack = s.stack[:0]
	}
	clear(s.visited)
	s.visitedHighWater = hw

	p.mu.Lock()
	if len(p.items) >= walkPagesScratchPoolMaxItems || p.totalVisitedEntries+hw > walkPagesScratchPoolMaxTotalVisitedEntries {
		evict := 0
		for evict < len(p.items) && (len(p.items)-evict >= walkPagesScratchPoolMaxItems || p.totalVisitedEntries+hw > walkPagesScratchPoolMaxTotalVisitedEntries) {
			p.totalVisitedEntries -= p.items[evict].visitedHighWater
			evict++
		}
		if evict > 0 {
			n := copy(p.items, p.items[evict:])
			clear(p.items[n:])
			p.items = p.items[:n]
		}
		if p.totalVisitedEntries < 0 {
			p.totalVisitedEntries = 0
		}
	}
	p.items = append(p.items, s)
	p.totalVisitedEntries += hw
	p.mu.Unlock()
	return true
}

func (p *walkPagesScratchFreelist) drain() {
	p.mu.Lock()
	clear(p.items)
	p.items = p.items[:0]
	p.totalVisitedEntries = 0
	p.mu.Unlock()
}

func (p *walkPagesScratchFreelist) stats() (count, totalVisitedEntries int) {
	p.mu.Lock()
	count = len(p.items)
	totalVisitedEntries = p.totalVisitedEntries
	p.mu.Unlock()
	return count, totalVisitedEntries
}

func (t *Tree) appendWalkChildren(pageID uint64, n node.Node, stack *[]uint64) error {
	switch n.Type() {
	case page.PageTypePrimaryDirectory:
		if pageID != t.rootPageID {
			return node.ErrPrimaryDirectory
		}
		directory, err := node.DecodePrimaryDirectory(n.Data())
		if err != nil {
			return err
		}
		base, _ := directory.Base()
		if err = t.validatePrimaryBase(n.Data()); err != nil {
			return err
		}
		*stack = append(*stack, base.Ref.Page)
		for i := 0; i < directory.Count(); i++ {
			entry, _ := directory.Entry(i)
			if _, _, err = t.selectPrimaryOperand(n.Data(), entry.Key, nil, nil, false); err != nil {
				return err
			}
			// Inline absence owns no physical component. Its zero operand
			// must never become a DATA page-zero retirement/read edge.
			if !entry.InlineAbsence() && entry.Operand.Ref.Kind == page.ChildRefPage {
				*stack = append(*stack, entry.Operand.Ref.Page)
			}
		}
	case page.PageTypeLeaf:
		// no children
	case page.PageTypeInternal:
		if err := n.WalkInternalChildren(stack, nil); err != nil {
			return err
		}
	default:
		return errors.New("invalid page type")
	}
	return nil
}

// WalkPages visits each pager-backed page reachable from the Tree's current
// root exactly once. Leaf pages stored in the value log (typed leaf-log child
// refs) are
// skipped. It is primarily intended for diagnostics, vacuuming, and tests.
func (t *Tree) WalkPages(fn func(pageID uint64, n node.Node) error) error {
	if t.rootPageID == 0 {
		return nil
	}
	if t.pager == nil {
		return errors.New("missing pager")
	}

	verifyAlways := t.pager.VerifyOnRead()
	rootNode, err := t.loadNodeView(t.rootPageID, verifyAlways)
	if err != nil {
		return err
	}
	if err := fn(t.rootPageID, rootNode); err != nil {
		return err
	}
	rootType := rootNode.Type()
	if rootType == page.PageTypeLeaf {
		return nil
	}
	if rootType != page.PageTypeInternal && rootType != page.PageTypePrimaryDirectory {
		return errors.New("invalid page type")
	}

	scratch := walkPagesScratchPool.get()
	defer walkPagesScratchPool.put(scratch)

	visited := scratch.visited
	scratch.stack = scratch.stack[:0]
	visited[t.rootPageID] = struct{}{}

	if err := t.appendWalkChildren(t.rootPageID, rootNode, &scratch.stack); err != nil {
		return err
	}

	for len(scratch.stack) > 0 {
		// pop
		top := len(scratch.stack) - 1
		pageID := scratch.stack[top]
		scratch.stack = scratch.stack[:top]

		if _, ok := visited[pageID]; ok {
			continue
		}
		visited[pageID] = struct{}{}

		n, err := t.loadNodeView(pageID, verifyAlways)
		if err != nil {
			return err
		}

		if err := fn(pageID, n); err != nil {
			return err
		}

		if err := t.appendWalkChildren(pageID, n, &scratch.stack); err != nil {
			return err
		}
	}

	return nil
}

// CollectPageIDs returns the sorted set of pager-backed page IDs reachable from
// the Tree root. Leaf pages stored in the value log are excluded.
func (t *Tree) CollectPageIDs() ([]uint64, error) {
	out := make([]uint64, 0, 1024)
	if err := t.WalkPages(func(pageID uint64, _ node.Node) error {
		out = append(out, pageID)
		return nil
	}); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}
