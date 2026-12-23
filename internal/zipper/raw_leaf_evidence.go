package zipper

import (
	"fmt"
	"math"

	"treedb.dev/engine/page"
	"treedb.dev/internal/pager"
)

// rawLeafEvidence counts final tree edges, not appends. It is attempt-local:
// only a successful point-put/point-delete DATA apply publishes the bound receipt.
type rawLeafEvidence struct {
	old, next     PointerRefCounts
	addedPtrs     []page.LeafLogPtr
	retiredPtrs   []page.LeafLogPtr
	pager         *pager.Pager
	input, output uint64
}

func checkedRawCount(dst *PointerRefCounts, id uint32, n uint64) error {
	if n > math.MaxInt64 || dst.Count(id) > math.MaxInt64-n {
		return fmt.Errorf("zipper: raw leaf reference overflow for %d", id)
	}
	dst.add(id, n)
	return nil
}
func (e *rawLeafEvidence) merge(src *rawLeafEvidence) error {
	for _, pair := range []struct{ dst, src *PointerRefCounts }{{&e.old, &src.old}, {&e.next, &src.next}} {
		var err error
		pair.src.ForEach(func(id uint32, n uint64) bool { err = checkedRawCount(pair.dst, id, n); return err == nil })
		if err != nil {
			return err
		}
	}
	if len(src.addedPtrs) > 0 {
		e.addedPtrs = append(e.addedPtrs, src.addedPtrs...)
	}
	if len(src.retiredPtrs) > 0 {
		e.retiredPtrs = append(e.retiredPtrs, src.retiredPtrs...)
	}
	return nil
}
func (e *rawLeafEvidence) replacement(old, next page.ChildRef, splits []Split) error {
	unchanged := len(splits) == 0 && old.Kind == page.ChildRefLeafLog && next.Kind == page.ChildRefLeafLog && next.Log == old.Log
	if old.Kind == page.ChildRefLeafLog {
		if err := checkedRawCount(&e.old, old.Log.ValueLogFileID(), 1); err != nil {
			return err
		}
		if !unchanged {
			e.retiredPtrs = append(e.retiredPtrs, old.Log)
		}
	}
	add := func(ref page.ChildRef) error {
		if ref.Kind == page.ChildRefLeafLog {
			if !unchanged {
				e.addedPtrs = append(e.addedPtrs, ref.Log)
			}
			return checkedRawCount(&e.next, ref.Log.ValueLogFileID(), 1)
		}
		return nil
	}
	if err := add(next); err != nil {
		return err
	}
	for _, s := range splits {
		if err := add(s.Ref); err != nil {
			return err
		}
	}
	return nil
}

func (e *rawLeafEvidence) remove(old page.ChildRef) error {
	if old.Kind == page.ChildRefLeafLog {
		if err := checkedRawCount(&e.old, old.Log.ValueLogFileID(), 1); err != nil {
			return err
		}
		e.retiredPtrs = append(e.retiredPtrs, old.Log)
	}
	return nil
}

func (e *rawLeafEvidence) mergeReplace(left, right, merged page.ChildRef) error {
	if err := e.remove(left); err != nil {
		return err
	}
	if err := e.remove(right); err != nil {
		return err
	}
	if merged.Kind == page.ChildRefLeafLog {
		e.addedPtrs = append(e.addedPtrs, merged.Log)
		return checkedRawCount(&e.next, merged.Log.ValueLogFileID(), 1)
	}
	return nil
}

func (e *rawLeafEvidence) rebalanceReplace(oldLeft, oldRight, newLeft, newRight page.ChildRef) error {
	if err := e.remove(oldLeft); err != nil {
		return err
	}
	if err := e.remove(oldRight); err != nil {
		return err
	}
	if newLeft.Kind == page.ChildRefLeafLog {
		e.addedPtrs = append(e.addedPtrs, newLeft.Log)
		if err := checkedRawCount(&e.next, newLeft.Log.ValueLogFileID(), 1); err != nil {
			return err
		}
	}
	if newRight.Kind == page.ChildRefLeafLog {
		e.addedPtrs = append(e.addedPtrs, newRight.Log)
		if err := checkedRawCount(&e.next, newRight.Log.ValueLogFileID(), 1); err != nil {
			return err
		}
	}
	return nil
}

// RawLeafReferenceDelta consumes the producer's scalar receipt while its source
// and output are still owned. A different pager/root pair cannot reuse it.
func (z *Zipper) RawLeafReferenceDelta(result *ApplyResult, input, output uint64, visit func(uint32, int64) error) (bool, error) {
	if z == nil || result == nil || result.RootID != output {
		return false, nil
	}
	e := &result.rawLeaves
	if e.pager == nil || e.pager != z.pager || e.input != input || e.output != output {
		return false, nil
	}
	var err error
	e.old.ForEach(func(id uint32, n uint64) bool { err = visit(id, -int64(n)); return err == nil })
	if err != nil {
		return false, err
	}
	e.next.ForEach(func(id uint32, n uint64) bool { err = visit(id, int64(n)); return err == nil })
	return err == nil, err
}

// RawLeafReferencePtrs returns the exact added and retired outer-leaf pointers
// recorded for the given (input, output) root transition on z.pager.
// Unchanged self-replacements are omitted from both slices.
func (z *Zipper) RawLeafReferencePtrs(result *ApplyResult, input, output uint64) (added, retired []page.LeafLogPtr, exact bool) {
	if z == nil || result == nil || result.RootID != output {
		return nil, nil, false
	}
	e := &result.rawLeaves
	if e.pager == nil || e.pager != z.pager || e.input != input || e.output != output {
		return nil, nil, false
	}
	return e.addedPtrs, e.retiredPtrs, true
}

// RetiredOuterLeafPtrs returns the outer-leaf pointers superseded or removed
// during this apply. Callers may invalidate these entries from read caches
// after the new root is published so their backing slots are reused.
func (r *ApplyResult) RetiredOuterLeafPtrs() []page.LeafLogPtr {
	if r == nil || len(r.rawLeaves.retiredPtrs) == 0 {
		return nil
	}
	return r.rawLeaves.retiredPtrs
}
