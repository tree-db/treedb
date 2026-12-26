package db

import (
	"errors"
	"sync"

	"treedb.dev/internal/freelist"
)

const nativeOrderedRootAllocBatchSize = 32

// allocTracker wraps the freelist allocator and remembers allocated pages so
// they can be returned if a write attempt is abandoned.
type allocTracker struct {
	alloc *freelist.Allocator
	mu    sync.Mutex
	pages []uint64
}

// appendOnlyPageAllocator scopes append-only allocation to a single build.
// Unlike Allocator.SetPreferAppend, it cannot change the allocation policy of
// another writer that shares the underlying allocator.
type appendOnlyPageAllocator struct {
	alloc *freelist.Allocator
}

func (a appendOnlyPageAllocator) Alloc(uint64) (uint64, error) {
	return a.alloc.AllocAppend()
}

func newAllocTracker(alloc *freelist.Allocator) *allocTracker {
	return &allocTracker{alloc: alloc}
}

func (t *allocTracker) Alloc(hint uint64) (uint64, error) {
	id, err := t.alloc.Alloc(hint)
	if err != nil {
		return 0, err
	}
	t.mu.Lock()
	t.pages = append(t.pages, id)
	t.mu.Unlock()
	return id, nil
}

func (t *allocTracker) AllocMany(count int, hint uint64) ([]uint64, error) {
	if count <= 0 {
		return nil, nil
	}
	ids, err := t.alloc.AllocMany(count, hint)
	if len(ids) > 0 {
		t.mu.Lock()
		t.pages = append(t.pages, ids...)
		t.mu.Unlock()
	}
	return ids, err
}

func (t *allocTracker) FreeMany(ids []uint64) error {
	if t == nil || t.alloc == nil || len(ids) == 0 {
		return nil
	}
	err := t.alloc.FreeMany(ids)
	processed := 0
	if err == nil {
		processed = len(ids)
	} else {
		var fe *freelist.FreeManyError
		if errors.As(err, &fe) {
			processed = fe.Processed
		}
	}
	if processed > len(ids) {
		processed = len(ids)
	}
	if processed > 0 {
		t.mu.Lock()
		for j := processed - 1; j >= 0; j-- {
			id := ids[j]
			for i := len(t.pages) - 1; i >= 0; i-- {
				if t.pages[i] == id {
					last := len(t.pages) - 1
					t.pages[i] = t.pages[last]
					t.pages = t.pages[:last]
					break
				}
			}
		}
		t.mu.Unlock()
	}
	return err
}

// batchAllocTracker leases page IDs from a shared allocTracker in fixed-size
// batches to amortize freelist and tracker mutex acquisitions during concurrent
// ordered-root builds. It intentionally exposes only Alloc (not AllocMany),
// preserving allocTracker's existing interface surface for Zipper callers.
type batchAllocTracker struct {
	mu      sync.Mutex
	tracker *allocTracker
	buf     [nativeOrderedRootAllocBatchSize]uint64
	pos     int
	end     int
}

func (b *batchAllocTracker) Alloc(hint uint64) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pos < b.end {
		id := b.buf[b.pos]
		b.pos++
		return id, nil
	}
	if b.tracker == nil {
		return 0, errors.New("treedb: nil alloc tracker")
	}
	ids, err := b.tracker.AllocMany(nativeOrderedRootAllocBatchSize, hint)
	if err != nil {
		if len(ids) > 0 {
			return 0, errors.Join(err, b.tracker.FreeMany(ids))
		}
		return 0, err
	}
	if len(ids) == 0 {
		return 0, errors.New("treedb: empty page batch allocation")
	}
	n := copy(b.buf[:], ids[1:])
	b.pos = 0
	b.end = n
	return ids[0], nil
}

func (b *batchAllocTracker) ReleaseUnused() error {
	b.mu.Lock()
	if b.pos >= b.end {
		b.pos, b.end = 0, 0
		b.mu.Unlock()
		return nil
	}
	var unused [nativeOrderedRootAllocBatchSize]uint64
	n := copy(unused[:], b.buf[b.pos:b.end])
	b.pos, b.end = 0, 0
	tracker := b.tracker
	b.mu.Unlock()
	if tracker == nil {
		return nil
	}
	return tracker.FreeMany(unused[:n])
}

func (t *allocTracker) Pages() []uint64 {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]uint64(nil), t.pages...)
}

func (t *allocTracker) Free(id uint64) error {
	if t == nil || t.alloc == nil {
		return nil
	}
	if err := t.alloc.Free(id); err != nil {
		return err
	}
	t.mu.Lock()
	for i := len(t.pages) - 1; i >= 0; i-- {
		if t.pages[i] == id {
			last := len(t.pages) - 1
			t.pages[i] = t.pages[last]
			t.pages = t.pages[:last]
			break
		}
	}
	t.mu.Unlock()
	return nil
}

func (t *allocTracker) FreeAll() error {
	if t == nil {
		return nil
	}
	t.mu.Lock()
	pages := append([]uint64(nil), t.pages...)
	t.pages = nil
	t.mu.Unlock()
	var firstErr error
	for _, id := range pages {
		if err := t.alloc.Free(id); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
