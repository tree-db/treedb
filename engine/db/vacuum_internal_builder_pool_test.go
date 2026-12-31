package db

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

type vacuumTestResetAlloc struct {
	next  uint64
	limit uint64
	fail  int // if > 0, fail on this 1-based call
	calls int
}

func (a *vacuumTestResetAlloc) Alloc(_ uint64) (uint64, error) {
	a.calls++
	if a.fail > 0 && a.calls >= a.fail {
		return 0, errors.New("injected alloc failure")
	}
	if a.limit > 0 && a.next >= a.limit {
		return 0, fmt.Errorf("allocator exhausted at %d (limit %d)", a.next, a.limit)
	}
	id := a.next
	a.next++
	return id, nil
}

func assertVacuumPageBufPoolUniqueAndBounded(t *testing.T) int {
	t.Helper()
	vacuumInternalPageBufPool.mu.Lock()
	defer vacuumInternalPageBufPool.mu.Unlock()
	n := len(vacuumInternalPageBufPool.items)
	if n > vacuumInternalPageBufPoolMaxBufs {
		t.Fatalf("vacuumInternalPageBufPool len=%d exceeds max %d", n, vacuumInternalPageBufPoolMaxBufs)
	}
	seen := make(map[*byte]struct{}, n)
	for i, buf := range vacuumInternalPageBufPool.items {
		if len(buf) != page.PageSize || cap(buf) != page.PageSize {
			t.Fatalf("pool[%d] len=%d cap=%d want %d, %d", i, len(buf), cap(buf), page.PageSize, page.PageSize)
		}
		ptr := &buf[0]
		if _, dup := seen[ptr]; dup {
			t.Fatalf("pool[%d] duplicate buffer pointer %p (double-put detected)", i, ptr)
		}
		seen[ptr] = struct{}{}
	}
	return n
}

func collectVacuumInternalTreeLeafRefs(t *testing.T, p *pager.Pager, rootID uint64) ([]page.ChildRef, int) {
	t.Helper()
	var refs []page.ChildRef
	pagesVisited := 0
	var walk func(pid uint64)
	walk = func(pid uint64) {
		data, err := p.Get(pid)
		if err != nil {
			t.Fatalf("p.Get(%d): %v", pid, err)
		}
		n := node.NewNodeView(data)
		if !n.VerifyChecksum() {
			t.Fatalf("checksum mismatch on internal page %d", pid)
		}
		if n.Type() != page.PageTypeInternal {
			t.Fatalf("page %d type=%d want PageTypeInternal", pid, n.Type())
		}
		pagesVisited++
		cnt := n.Count()
		for i := uint16(0); i < cnt; i++ {
			_, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(pid=%d, i=%d): %v", pid, i, err)
			}
			switch ref.Kind {
			case page.ChildRefLeafLog:
				refs = append(refs, ref)
			case page.ChildRefPage:
				walk(ref.Page)
			default:
				t.Fatalf("unexpected child ref kind %d on page %d", ref.Kind, pid)
			}
		}
	}
	walk(rootID)
	return refs, pagesVisited
}

func TestVacuumInternalTreeBuilder_ReusesPageBufsAcrossFlushesAndDoubleGC(t *testing.T) {
	vacuumInternalPageBufPool.drain()
	t.Cleanup(vacuumInternalPageBufPool.drain)

	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "vacuum_pool.db"), 4<<20)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer p.Close()

	const maxPages = 512
	if _, err := p.Alloc(maxPages); err != nil {
		t.Fatalf("p.Alloc: %v", err)
	}

	const numLeaves = 1500
	keys := make([][]byte, numLeaves)
	wantRefs := make([]page.ChildRef, numLeaves)
	for i := 0; i < numLeaves; i++ {
		keys[i] = fmt.Appendf(nil, "k/prefix/segment/%06d", i)
		wantRefs[i] = page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           7,
			Offset:           uint64(i+1) * 4096,
			RecordLengthHint: 4096,
		})
	}

	buildAndVerify := func(pass int) int {
		alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages}
		b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, true)
		if err != nil {
			t.Fatalf("pass %d: newVacuumInternalTreeBuilderWithOptions: %v", pass, err)
		}
		defer b.releaseScratch()
		for i := 0; i < numLeaves; i++ {
			if err := b.append(keys[i], wantRefs[i]); err != nil {
				t.Fatalf("pass %d: append(%d): %v", pass, i, err)
			}
		}
		levelsUsed := len(b.levels)
		if levelsUsed < 2 {
			t.Fatalf("pass %d: expected multi-level tree (>=2 levels), got %d", pass, levelsUsed)
		}
		rootID, err := b.finish()
		if err != nil {
			t.Fatalf("pass %d: finish: %v", pass, err)
		}
		gotRefs, pagesVisited := collectVacuumInternalTreeLeafRefs(t, p, rootID)
		if pagesVisited < 4 {
			t.Fatalf("pass %d: expected multiple internal pages, got %d", pass, pagesVisited)
		}
		if len(gotRefs) != len(wantRefs) {
			t.Fatalf("pass %d: collected %d leaf refs, want %d", pass, len(gotRefs), len(wantRefs))
		}
		for i := range wantRefs {
			if gotRefs[i] != wantRefs[i] {
				t.Fatalf("pass %d: leaf ref[%d]=%+v want %+v", pass, i, gotRefs[i], wantRefs[i])
			}
		}
		return levelsUsed
	}

	levelsUsed := buildAndVerify(0)

	// Two full GC cycles clear sync.Pool's primary + victim caches; the strong
	// bounded freelist must retain warm 4 KiB page buffers across both cycles.
	runtime.GC()
	runtime.GC()

	pooledAfter0 := assertVacuumPageBufPoolUniqueAndBounded(t)
	if pooledAfter0 != levelsUsed {
		t.Fatalf("after pass 0 + double GC: pool stats=%d want %d", pooledAfter0, levelsUsed)
	}

	for pass := 1; pass <= 3; pass++ {
		gotLevels := buildAndVerify(pass)
		runtime.GC()
		runtime.GC()
		pooled := assertVacuumPageBufPoolUniqueAndBounded(t)
		if pooled != gotLevels {
			t.Fatalf("pass %d after double GC: pool stats=%d want %d", pass, pooled, gotLevels)
		}
	}
}

func TestVacuumInternalTreeBuilder_PoolBoundsAndPutValidation(t *testing.T) {
	vacuumInternalPageBufPool.drain()
	t.Cleanup(vacuumInternalPageBufPool.drain)

	// Reject nil, wrong len, and wrong cap buffers without clearing them.
	if vacuumInternalPageBufPool.put(nil) {
		t.Fatal("pool accepted nil slice")
	}
	oversized := bytes.Repeat([]byte{0xAB}, page.PageSize*2)
	if vacuumInternalPageBufPool.put(oversized[:page.PageSize]) {
		t.Fatal("pool accepted slice with cap != PageSize")
	}
	if oversized[0] != 0xAB {
		t.Fatalf("rejected oversized-cap slice was cleared: byte[0]=0x%02x", oversized[0])
	}
	short := bytes.Repeat([]byte{0xCD}, page.PageSize-1)
	if vacuumInternalPageBufPool.put(short) {
		t.Fatal("pool accepted slice with len < PageSize")
	}
	if short[0] != 0xCD {
		t.Fatalf("rejected short slice was cleared: byte[0]=0x%02x", short[0])
	}
	zeroLenCap4K := make([]byte, page.PageSize)
	zeroLenCap4K[0] = 0xEF
	if vacuumInternalPageBufPool.put(zeroLenCap4K[:0]) {
		t.Fatal("pool accepted 0-len slice with cap==PageSize")
	}
	if zeroLenCap4K[0] != 0xEF {
		t.Fatalf("rejected 0-len slice was cleared: byte[0]=0x%02x", zeroLenCap4K[0])
	}
	if got := vacuumInternalPageBufPool.stats(); got != 0 {
		t.Fatalf("pool stats=%d want 0 after rejected puts", got)
	}

	// Valid PageSize buffer is cleared on put and reused on get (identical backing).
	valid := bytes.Repeat([]byte{0x77}, page.PageSize)
	origPtr := &valid[0]
	if !vacuumInternalPageBufPool.put(valid) {
		t.Fatal("pool rejected valid PageSize buffer")
	}
	if got := vacuumInternalPageBufPool.stats(); got != 1 {
		t.Fatalf("pool stats=%d want 1", got)
	}
	reused := vacuumInternalPageBufPool.get()
	if len(reused) != page.PageSize || cap(reused) != page.PageSize {
		t.Fatalf("reused len=%d cap=%d want %d, %d", len(reused), cap(reused), page.PageSize, page.PageSize)
	}
	if &reused[0] != origPtr {
		t.Fatal("get did not reuse put buffer")
	}
	for i, b := range reused {
		if b != 0 {
			t.Fatalf("reused byte[%d]=0x%02x want 0", i, b)
		}
	}

	// Enforce vacuumInternalPageBufPoolMaxBufs (32) hard cap.
	for i := 0; i < vacuumInternalPageBufPoolMaxBufs+8; i++ {
		accepted := vacuumInternalPageBufPool.put(make([]byte, page.PageSize))
		if i < vacuumInternalPageBufPoolMaxBufs && !accepted {
			t.Fatalf("put %d within cap rejected", i)
		}
		if i >= vacuumInternalPageBufPoolMaxBufs && accepted {
			t.Fatalf("put %d beyond cap accepted", i)
		}
	}
	if got := assertVacuumPageBufPoolUniqueAndBounded(t); got != vacuumInternalPageBufPoolMaxBufs {
		t.Fatalf("pool stats=%d want %d", got, vacuumInternalPageBufPoolMaxBufs)
	}
}

func TestVacuumInternalTreeBuilder_UncompressedFallbacksAndErrorCleanup(t *testing.T) {
	t.Run("EmptyLevelAppendUncompressedFallback", func(t *testing.T) {
		vacuumInternalPageBufPool.drain()
		t.Cleanup(vacuumInternalPageBufPool.drain)

		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "vacuum_fallback_append.db"), 4<<20)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer p.Close()

		const maxPages = 32
		if _, err := p.Alloc(maxPages); err != nil {
			t.Fatalf("p.Alloc: %v", err)
		}

		// With internalPrefixCompression=true and internalCompactChildRefs=false,
		// a 4058-byte first leaf separator overflows the prefix-compressed empty
		// level-0 page and triggers the in-place uncompressed fallback in append().
		wideKey := bytes.Repeat([]byte("a"), 4058)
		wantRef := page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           9,
			Offset:           4096,
			RecordLengthHint: 4096,
		})

		alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages}
		b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, false)
		if err != nil {
			t.Fatalf("newVacuumInternalTreeBuilderWithOptions: %v", err)
		}
		defer b.releaseScratch()
		if err := b.append(wideKey, wantRef); err != nil {
			t.Fatalf("append 4058B separator: %v", err)
		}
		rootID, err := b.finish()
		if err != nil {
			t.Fatalf("finish: %v", err)
		}

		data, err := p.Get(rootID)
		if err != nil {
			t.Fatalf("p.Get(root=%d): %v", rootID, err)
		}
		n := node.NewNodeView(data)
		if !n.VerifyChecksum() {
			t.Fatalf("bad checksum on uncompressed fallback root page %d", rootID)
		}
		if n.InternalPrefixCompressedEnabled() {
			t.Fatalf("root page %d remained prefix-compressed; expected empty-level uncompressed fallback in append()", rootID)
		}
		gotRefs, pagesVisited := collectVacuumInternalTreeLeafRefs(t, p, rootID)
		if pagesVisited != 1 || len(gotRefs) != 1 || gotRefs[0] != wantRef {
			t.Fatalf("pages=%d refs=%+v want 1, [%+v]", pagesVisited, gotRefs, wantRef)
		}
		if pooled := assertVacuumPageBufPoolUniqueAndBounded(t); pooled != 1 {
			t.Fatalf("after empty-level append fallback: pooled=%d want 1", pooled)
		}
	})

	t.Run("ParentTwoEntryUncompressedSwapFallback", func(t *testing.T) {
		vacuumInternalPageBufPool.drain()
		t.Cleanup(vacuumInternalPageBufPool.drain)

		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "vacuum_fallback_parent.db"), 4<<20)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer p.Close()

		const maxPages = 64
		if _, err := p.Alloc(maxPages); err != nil {
			t.Fatalf("p.Alloc: %v", err)
		}

		// With internalPrefixCompression=true and internalCompactChildRefs=false:
		// 1) Entry 0 ("a") goes onto level-0 page 0.
		// 2) Entry 1 (4056B separator) overflows level-0 page 0 -> flushes page 0
		//    and adds ("", pid0) to prefix-compressed level-1 parent (Count()==1),
		//    then starts level-0 page 1 with lb.startKey=4056B and entryKey="".
		// 3) finish() flushes page 1 and calls addParentChild(0, 4056B, pid1):
		//    prefix-compressed level-1 rejects the 4056B second separator, triggering
		//    the 2-entry uncompressed candidate swap in addParentChild(), adopting
		//    fbBuf and returning the original parent.buf to vacuumInternalPageBufPool.
		k0 := []byte("a")
		k1 := bytes.Repeat([]byte("b"), 4056)
		wantRefs := []page.ChildRef{
			page.LeafLogChildRef(page.LeafLogPtr{FileID: 9, Offset: 4096, RecordLengthHint: 4096}),
			page.LeafLogChildRef(page.LeafLogPtr{FileID: 9, Offset: 8192, RecordLengthHint: 4096}),
		}

		alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages}
		b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, false)
		if err != nil {
			t.Fatalf("newVacuumInternalTreeBuilderWithOptions: %v", err)
		}
		defer b.releaseScratch()
		if err := b.append(k0, wantRefs[0]); err != nil {
			t.Fatalf("append k0: %v", err)
		}
		if err := b.append(k1, wantRefs[1]); err != nil {
			t.Fatalf("append k1 (4056B): %v", err)
		}
		if len(b.levels) != 2 {
			t.Fatalf("expected 2 levels before finish, got %d", len(b.levels))
		}
		// Before finish triggers the parent swap, pool must still be empty (both
		// level buffers are actively checked out).
		if got := vacuumInternalPageBufPool.stats(); got != 0 {
			t.Fatalf("pre-swap pool stats=%d want 0", got)
		}
		origParentBufPtr := &b.levels[1].buf[0]

		rootID, err := b.finish()
		if err != nil {
			t.Fatalf("finish: %v", err)
		}

		data, err := p.Get(rootID)
		if err != nil {
			t.Fatalf("p.Get(root=%d): %v", rootID, err)
		}
		n := node.NewNodeView(data)
		if !n.VerifyChecksum() {
			t.Fatalf("bad checksum on parent fallback root page %d", rootID)
		}
		if n.InternalPrefixCompressedEnabled() {
			t.Fatalf("parent root page %d remained prefix-compressed; expected 2-entry uncompressed swap fallback", rootID)
		}
		if n.Count() != 2 {
			t.Fatalf("parent root page %d count=%d want 2", rootID, n.Count())
		}
		gotRefs, pagesVisited := collectVacuumInternalTreeLeafRefs(t, p, rootID)
		if pagesVisited != 3 || len(gotRefs) != 2 || gotRefs[0] != wantRefs[0] || gotRefs[1] != wantRefs[1] {
			t.Fatalf("pages=%d refs=%+v want 3, %+v", pagesVisited, gotRefs, wantRefs)
		}

		// 2 level buffers (level 0 + adopted fbBuf) + 1 swapped-out original
		// parent.buf = 3 unique pooled buffers with zero leaks or double-puts.
		pooled := assertVacuumPageBufPoolUniqueAndBounded(t)
		if pooled != 3 {
			t.Fatalf("after parent swap fallback: pooled=%d want 3 (2 levels + 1 swapped original parent buf)", pooled)
		}
		vacuumInternalPageBufPool.mu.Lock()
		foundOrig := 0
		for _, buf := range vacuumInternalPageBufPool.items {
			if &buf[0] == origParentBufPtr {
				foundOrig++
			}
		}
		vacuumInternalPageBufPool.mu.Unlock()
		if foundOrig != 1 {
			t.Fatalf("original parent.buf count in pool=%d want 1", foundOrig)
		}
	})

	t.Run("ParentTwoEntryUncompressedFallbackRejectedReturnsCandidate", func(t *testing.T) {
		vacuumInternalPageBufPool.drain()
		t.Cleanup(vacuumInternalPageBufPool.drain)

		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "vacuum_fallback_reject.db"), 4<<20)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer p.Close()

		const maxPages = 64
		if _, err := p.Alloc(maxPages); err != nil {
			t.Fatalf("p.Alloc: %v", err)
		}

		// A 4070B second separator cannot fit in a 2-entry uncompressed parent
		// page either, so the 2-entry fallback rejects and returns fbBuf to the
		// pool before addParentChild returns ErrNodeFull.
		k0 := []byte("a")
		k1 := bytes.Repeat([]byte("c"), 4070)
		ref0 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 9, Offset: 4096, RecordLengthHint: 4096})
		ref1 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 9, Offset: 8192, RecordLengthHint: 4096})

		alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages}
		b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, false)
		if err != nil {
			t.Fatalf("newVacuumInternalTreeBuilderWithOptions: %v", err)
		}
		defer b.releaseScratch()
		if err := b.append(k0, ref0); err != nil {
			t.Fatalf("append k0: %v", err)
		}
		if err := b.append(k1, ref1); err != nil {
			t.Fatalf("append k1 (4070B): %v", err)
		}
		_, err = b.finish()
		if !errors.Is(err, node.ErrNodeFull) {
			t.Fatalf("finish with 4070B separator err=%v want ErrNodeFull", err)
		}
		// 2 level buffers + 1 rejected fbBuf = 3 unique pooled buffers.
		if pooled := assertVacuumPageBufPoolUniqueAndBounded(t); pooled != 3 {
			t.Fatalf("after rejected parent fallback: pooled=%d want 3", pooled)
		}
	})

	t.Run("ErrorPathAndIdempotentReleaseScratch", func(t *testing.T) {
		vacuumInternalPageBufPool.drain()
		t.Cleanup(vacuumInternalPageBufPool.drain)

		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "vacuum_err.db"), 4<<20)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer p.Close()

		const maxPages = 64
		if _, err := p.Alloc(maxPages); err != nil {
			t.Fatalf("p.Alloc: %v", err)
		}

		// Fail on the 2nd page allocation: flush #1 succeeds and allocates level 1,
		// then flush #2 fails with >= 2 levels holding borrowed page buffers.
		alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages, fail: 2}
		b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, true)
		if err != nil {
			t.Fatalf("newVacuumInternalTreeBuilderWithOptions: %v", err)
		}
		var gotErr error
		for i := 0; i < 2000; i++ {
			k := fmt.Appendf(nil, "err/key/%06d", i)
			ref := page.LeafLogChildRef(page.LeafLogPtr{FileID: 3, Offset: uint64(i+1) * 4096, RecordLengthHint: 4096})
			if err := b.append(k, ref); err != nil {
				gotErr = err
				break
			}
		}
		if gotErr == nil {
			t.Fatal("expected injected allocator error during append/flush")
		}
		levelsCreated := len(b.levels)
		if levelsCreated < 2 {
			t.Fatalf("expected >=2 levels before error, got %d", levelsCreated)
		}

		b.releaseScratch()
		// Second call must be idempotent (zero double-puts).
		b.releaseScratch()

		pooled := assertVacuumPageBufPoolUniqueAndBounded(t)
		if pooled != levelsCreated {
			t.Fatalf("after error releaseScratch: pooled=%d want %d", pooled, levelsCreated)
		}
	})
}

func TestVacuumInternalTreeBuilder_OnWriteParityAndNilGuard(t *testing.T) {
	vacuumInternalPageBufPool.drain()
	t.Cleanup(vacuumInternalPageBufPool.drain)

	const (
		maxPages  = 512
		numLeaves = 1000
	)
	keys := make([][]byte, numLeaves)
	wantRefs := make([]page.ChildRef, numLeaves)
	for i := 0; i < numLeaves; i++ {
		keys[i] = fmt.Appendf(nil, "parity/key/%06d", i)
		wantRefs[i] = page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           5,
			Offset:           uint64(i+1) * 4096,
			RecordLengthHint: 4096,
		})
	}

	build := func(withObserver bool) (*pager.Pager, uint64, map[uint64][]uint64) {
		p, err := pager.Open(filepath.Join(t.TempDir(), "parity.db"), 4<<20)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		if _, err := p.Alloc(maxPages); err != nil {
			_ = p.Close()
			t.Fatalf("p.Alloc: %v", err)
		}
		alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages}
		b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, true)
		if err != nil {
			_ = p.Close()
			t.Fatalf("newVacuumInternalTreeBuilderWithOptions: %v", err)
		}
		defer b.releaseScratch()

		var observed map[uint64][]uint64
		if withObserver {
			observed = make(map[uint64][]uint64)
			b.onWrite = func(pid uint64, children []uint64) {
				// Retain the slice directly without copying to verify fresh-slice
				// semantics across flushes.
				observed[pid] = children
			}
		}
		for i := 0; i < numLeaves; i++ {
			if err := b.append(keys[i], wantRefs[i]); err != nil {
				_ = p.Close()
				t.Fatalf("append(%d): %v", i, err)
			}
		}
		if !withObserver {
			for lvl, lb := range b.levels {
				if lb.children != nil {
					_ = p.Close()
					t.Fatalf("level %d allocated children slice when onWrite==nil: len=%d", lvl, len(lb.children))
				}
			}
		}
		rootID, err := b.finish()
		if err != nil {
			_ = p.Close()
			t.Fatalf("finish: %v", err)
		}
		return p, rootID, observed
	}

	pNil, rootNil, _ := build(false)
	defer pNil.Close()
	pObs, rootObs, observed := build(true)
	defer pObs.Close()

	if rootNil != rootObs {
		t.Fatalf("root mismatch: nilObserver=%d withObserver=%d", rootNil, rootObs)
	}
	refsNil, pagesNil := collectVacuumInternalTreeLeafRefs(t, pNil, rootNil)
	refsObs, pagesObs := collectVacuumInternalTreeLeafRefs(t, pObs, rootObs)
	if pagesNil != pagesObs || len(refsNil) != len(refsObs) {
		t.Fatalf("tree parity mismatch: pages=%d/%d refs=%d/%d", pagesNil, pagesObs, len(refsNil), len(refsObs))
	}
	for i := range refsNil {
		if refsNil[i] != refsObs[i] {
			t.Fatalf("ref[%d] mismatch: %+v vs %+v", i, refsNil[i], refsObs[i])
		}
	}
	if len(observed) != pagesObs {
		t.Fatalf("observed %d written pages, want %d", len(observed), pagesObs)
	}
	// Verify every parent page's observed children match its on-disk child page IDs.
	for pid, children := range observed {
		data, err := pObs.Get(pid)
		if err != nil {
			t.Fatalf("pObs.Get(%d): %v", pid, err)
		}
		n := node.NewNodeView(data)
		var diskChildren []uint64
		for i := uint16(0); i < n.Count(); i++ {
			_, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(%d,%d): %v", pid, i, err)
			}
			if ref.Kind == page.ChildRefPage {
				diskChildren = append(diskChildren, ref.Page)
			}
		}
		if len(children) != len(diskChildren) {
			t.Fatalf("pid %d observed children=%v want %v", pid, children, diskChildren)
		}
		for i := range diskChildren {
			if children[i] != diskChildren[i] {
				t.Fatalf("pid %d observed child[%d]=%d want %d", pid, i, children[i], diskChildren[i])
			}
		}
	}
}

func TestVacuumInternalTreeBuilder_ConcurrentRaceStress(t *testing.T) {
	vacuumInternalPageBufPool.drain()
	t.Cleanup(vacuumInternalPageBufPool.drain)

	const (
		workers   = 8
		loops     = 5
		maxPages  = 256
		numLeaves = 600
	)
	keys := make([][]byte, numLeaves)
	wantRefs := make([]page.ChildRef, numLeaves)
	for i := 0; i < numLeaves; i++ {
		keys[i] = fmt.Appendf(nil, "race/k/%06d", i)
		wantRefs[i] = page.LeafLogChildRef(page.LeafLogPtr{
			FileID:           11,
			Offset:           uint64(i+1) * 4096,
			RecordLengthHint: 4096,
		})
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		dir := t.TempDir()
		wg.Add(1)
		go func(id int, dir string) {
			defer wg.Done()
			p, err := pager.Open(filepath.Join(dir, "race.db"), 4<<20)
			if err != nil {
				errCh <- err
				return
			}
			defer p.Close()
			if _, err := p.Alloc(maxPages); err != nil {
				errCh <- err
				return
			}
			for l := 0; l < loops; l++ {
				alloc := &vacuumTestResetAlloc{next: 1, limit: maxPages}
				b, err := newVacuumInternalTreeBuilderWithOptions(p, alloc, false, true, true)
				if err != nil {
					errCh <- err
					return
				}
				for i := 0; i < numLeaves; i++ {
					if err := b.append(keys[i], wantRefs[i]); err != nil {
						b.releaseScratch()
						errCh <- err
						return
					}
				}
				rootID, err := b.finish()
				if err != nil {
					errCh <- err
					return
				}
				data, err := p.Get(rootID)
				if err != nil {
					errCh <- err
					return
				}
				n := node.NewNodeView(data)
				if !n.VerifyChecksum() {
					errCh <- fmt.Errorf("worker %d loop %d: bad root checksum", id, l)
					return
				}
			}
		}(w, dir)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent vacuumInternalTreeBuilder failed: %v", err)
	}
	pooled := assertVacuumPageBufPoolUniqueAndBounded(t)
	if pooled == 0 {
		t.Fatal("expected pooled buffers > 0 after concurrent builds")
	}
}
