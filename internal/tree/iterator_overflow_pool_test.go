package tree

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

type overflowPoolTestReader struct {
	vals map[page.ValuePtr][]byte
}

func (r *overflowPoolTestReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return r.ReadUnsafe(ptr)
}

func (r *overflowPoolTestReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	v, ok := r.vals[ptr]
	if !ok {
		return nil, fmt.Errorf("missing ptr %v", ptr)
	}
	return append([]byte(nil), v...), nil
}

func (r *overflowPoolTestReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	for i, ptr := range ptrs {
		v, ok := r.vals[ptr]
		if !ok {
			return nil, fmt.Errorf("missing ptr %v", ptr)
		}
		dst[i] = append(dst[i][:0], v...)
	}
	return dst, nil
}

var overflowPoolTestFileSeq atomic.Uint32

func buildOverflowPoolTestTree(t *testing.T, groups [][]int, keyFromVal bool) (*Tree, [][]byte, [][]byte, func()) {
	t.Helper()
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	fileID := page.ValueLogFileID(100 + overflowPoolTestFileSeq.Add(1))
	reader := &overflowPoolTestReader{vals: make(map[page.ValuePtr][]byte)}

	numLeaves := len(groups)
	allocPages := numLeaves
	if numLeaves > 1 {
		allocPages = numLeaves + 1
	}
	firstLeafID, err := p.Alloc(allocPages)
	if err != nil {
		_ = p.Close()
		t.Fatalf("pager.Alloc: %v", err)
	}

	var (
		keys     [][]byte
		expected [][]byte
		sepKeys  = make([][]byte, numLeaves)
		keySeq   = 0
	)
	for g, sizes := range groups {
		leafID := firstLeafID + uint64(g)
		buf, err := p.GetForWrite(leafID)
		if err != nil {
			_ = p.Close()
			t.Fatalf("GetForWrite(%d): %v", leafID, err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
			LeafColumnar:          true,
			LeafPrefixCompression: true,
		})
		b.SetPageID(leafID)
		groupOffset := uint64((g + 1) * 65536)
		for j, sz := range sizes {
			k := []byte(fmt.Sprintf("k/%06d", keySeq))
			var val []byte
			if keyFromVal && sz >= len(k) {
				// Embed a valid seek key in the prefix so Seek(it.UnsafeValue()[:len(k)])
				// and Seek(it.UnsafeValue()) exercise aliased value views directly.
				val = bytes.Repeat([]byte{byte(1 + (keySeq % 250))}, sz)
				copy(val, k)
			} else {
				val = bytes.Repeat([]byte{byte(1 + (keySeq % 250))}, sz)
			}
			ptr := page.ValuePtr{
				FileID: fileID,
				Offset: groupOffset,
				Length: page.ValuePtrMarkGrouped(32768, uint8(j)),
			}
			if j == 0 {
				sepKeys[g] = k
			}
			if err := b.AddLeafEntry(k, nil, node.FlagPointer, ptr); err != nil {
				_ = p.Close()
				t.Fatalf("AddLeafEntry(%d,%d): %v", g, j, err)
			}
			reader.vals[ptr] = append([]byte(nil), val...)
			keys = append(keys, k)
			expected = append(expected, val)
			keySeq++
		}
		b.Finish()
	}

	rootID := firstLeafID
	if numLeaves > 1 {
		rootID = firstLeafID + uint64(numLeaves)
		rootBuf, err := p.GetForWrite(rootID)
		if err != nil {
			_ = p.Close()
			t.Fatalf("GetForWrite root: %v", err)
		}
		rb := node.NewBuilder(rootBuf, page.PageTypeInternal)
		rb.SetPageID(rootID)
		for li := 0; li < numLeaves; li++ {
			if err := rb.AddInternalChild(sepKeys[li], firstLeafID+uint64(li)); err != nil {
				_ = p.Close()
				t.Fatalf("AddInternalChild(%d): %v", li, err)
			}
		}
		rb.Finish()
	}

	tr := New(p, reader, rootID)
	return tr, keys, expected, func() { _ = p.Close() }
}

func makeOverflowGroup(count, size int) []int {
	out := make([]int, count)
	for i := range out {
		out[i] = size
	}
	return out
}

func TestIteratorPrefetchOverflow_BoundedFreelistReusesAcrossCloseAndIdleDrops(t *testing.T) {
	t.Run("FreelistZeroingBoundsAndContention", func(t *testing.T) {
		drainIteratorOverflowFreelist()
		defer drainIteratorOverflowFreelist()

		// Non-exact or out-of-range caps must be rejected cleanly.
		for _, badCap := range []int{0, 512, 1 << 10, 3 << 10, 12 << 10, 128 << 10} {
			if idx := iteratorOverflowClassIndex(badCap); idx != -1 {
				t.Fatalf("iteratorOverflowClassIndex(%d) = %d, want -1", badCap, idx)
			}
			releasePrefetchOverflowBuf(make([]byte, badCap), badCap)
		}
		if got := iteratorOverflowFreelistIdleBytes(); got != 0 {
			t.Fatalf("non-class buffers entered freelist: idleBytes=%d", got)
		}

		// Every power-of-two class in [2 KiB .. 64 KiB] must round-trip with
		// dirty prefix zeroed and backing pointer reused.
		for i, c := range iteratorOverflowFreelistCaps {
			if idx := iteratorOverflowClassIndex(c); idx != i {
				t.Fatalf("classIndex(%d)=%d want %d", c, idx, i)
			}
			raw := make([]byte, c)
			for j := range raw {
				raw[j] = 0xAB
			}
			ptr := &raw[0]
			dirty := c / 2
			releasePrefetchOverflowBuf(raw[:dirty], dirty)
			if got := iteratorOverflowFreelistIdleBytes(); got != c {
				t.Fatalf("class %d idleBytes=%d want %d", c, got, c)
			}
			reused := acquirePrefetchOverflowBuf(c)
			if cap(reused) != c || len(reused) != 0 {
				t.Fatalf("reused len=%d cap=%d want 0, %d", len(reused), cap(reused), c)
			}
			full := reused[:c]
			if &full[0] != ptr {
				t.Fatalf("class %d did not reuse released buffer", c)
			}
			for j := 0; j < dirty; j++ {
				if full[j] != 0 {
					t.Fatalf("class %d dirty byte[%d]=0x%02x want 0", c, j, full[j])
				}
			}
			if got := iteratorOverflowFreelistIdleBytes(); got != 0 {
				t.Fatalf("after acquire class %d idleBytes=%d want 0", c, got)
			}
		}

		// Enforce 4 MiB hard idle byte cap.
		const slotCap = 64 << 10
		excess := (iteratorOverflowFreelistMaxIdleBytes / slotCap) + 16
		for i := 0; i < excess; i++ {
			releasePrefetchOverflowBuf(make([]byte, 0, slotCap), 0)
		}
		if got := iteratorOverflowFreelistIdleBytes(); got != iteratorOverflowFreelistMaxIdleBytes {
			t.Fatalf("idleBytes=%d want exact cap %d", got, iteratorOverflowFreelistMaxIdleBytes)
		}
		drainIteratorOverflowFreelist()
		if got := iteratorOverflowFreelistIdleBytes(); got != 0 {
			t.Fatalf("drain left idleBytes=%d", got)
		}

		// Non-blocking behavior under lock contention: neither acquire nor
		// release may block when iteratorOverflowFreelist.mu is held.
		iteratorOverflowFreelist.mu.Lock()
		done := make(chan struct{})
		go func() {
			b := acquirePrefetchOverflowBuf(16 << 10)
			if cap(b) != 16<<10 || len(b) != 0 {
				t.Errorf("contended acquire cap=%d len=%d", cap(b), len(b))
			}
			releasePrefetchOverflowBuf(b, 0)
			close(done)
		}()
		<-done
		iteratorOverflowFreelist.mu.Unlock()
		if got := iteratorOverflowFreelistIdleBytes(); got != 0 {
			t.Fatalf("contended release unexpectedly stored bytes=%d", got)
		}
	})

	t.Run("ColdClassEvictionPreventsStarvation", func(t *testing.T) {
		drainIteratorOverflowFreelist()
		defer drainIteratorOverflowFreelist()

		assertFreelistInvariants := func(step string) {
			t.Helper()
			iteratorOverflowFreelist.mu.Lock()
			defer iteratorOverflowFreelist.mu.Unlock()
			sum := 0
			for i, b := range iteratorOverflowFreelist.buckets {
				wantClassBytes := len(b) * iteratorOverflowFreelistCaps[i]
				if iteratorOverflowFreelist.classBytes[i] != wantClassBytes {
					t.Fatalf("%s: class[%d] classBytes=%d want %d (len=%d)",
						step, i, iteratorOverflowFreelist.classBytes[i], wantClassBytes, len(b))
				}
				sum += wantClassBytes
			}
			if iteratorOverflowFreelist.idleBytes != sum {
				t.Fatalf("%s: idleBytes=%d want sum(classBytes)=%d", step, iteratorOverflowFreelist.idleBytes, sum)
			}
			if iteratorOverflowFreelist.idleBytes > iteratorOverflowFreelistMaxIdleBytes {
				t.Fatalf("%s: idleBytes=%d exceeds cap %d", step, iteratorOverflowFreelist.idleBytes, iteratorOverflowFreelistMaxIdleBytes)
			}
		}

		// Fill the 64 KiB class to the full 4 MiB global idle cap.
		const coldCap = 64 << 10
		for i := 0; i < iteratorOverflowFreelistMaxIdleBytes/coldCap; i++ {
			releasePrefetchOverflowBuf(make([]byte, 0, coldCap), 0)
		}
		assertFreelistInvariants("after filling 64 KiB class")
		if got := iteratorOverflowFreelistIdleBytes(); got != iteratorOverflowFreelistMaxIdleBytes {
			t.Fatalf("cold fill idleBytes=%d want %d", got, iteratorOverflowFreelistMaxIdleBytes)
		}

		// Switching to 16 KiB buffers must evict cold 64 KiB buffers and admit
		// and reuse the 16 KiB buffer with identical backing storage.
		const midCap = 16 << 10
		midBuf := make([]byte, midCap)
		for i := range midBuf {
			midBuf[i] = 0xCD
		}
		midPtr := &midBuf[0]
		releasePrefetchOverflowBuf(midBuf[:4096], 4096)
		assertFreelistInvariants("after releasing first 16 KiB into full freelist")

		reusedMid := acquirePrefetchOverflowBuf(midCap)
		if cap(reusedMid) != midCap || len(reusedMid) != 0 {
			t.Fatalf("reused 16 KiB len=%d cap=%d want 0, %d", len(reusedMid), cap(reusedMid), midCap)
		}
		if &reusedMid[:midCap][0] != midPtr {
			t.Fatalf("16 KiB buffer was not admitted/reused after cold 64 KiB saturation")
		}
		for i := 0; i < 4096; i++ {
			if reusedMid[:midCap][i] != 0 {
				t.Fatalf("16 KiB dirty byte[%d]=0x%02x want 0", i, reusedMid[:midCap][i])
			}
		}
		assertFreelistInvariants("after re-acquiring 16 KiB")

		// Release enough 16 KiB buffers to reach fair share and confirm the
		// freelist remains strictly bounded at every step.
		midTarget := (iteratorOverflowFreelistFairShareBytes + midCap - 1) / midCap
		for i := 0; i < midTarget+4; i++ {
			releasePrefetchOverflowBuf(make([]byte, 0, midCap), 0)
			assertFreelistInvariants("filling 16 KiB to fair share")
		}
		midIdx := iteratorOverflowClassIndex(midCap)
		iteratorOverflowFreelist.mu.Lock()
		midBytesBeforeExtra := iteratorOverflowFreelist.classBytes[midIdx]
		coldBytesBeforeExtra := iteratorOverflowFreelist.classBytes[iteratorOverflowClassIndex(coldCap)]
		iteratorOverflowFreelist.mu.Unlock()
		if midBytesBeforeExtra < iteratorOverflowFreelistFairShareBytes {
			t.Fatalf("16 KiB classBytes=%d want >= fairShare %d", midBytesBeforeExtra, iteratorOverflowFreelistFairShareBytes)
		}

		// Once 16 KiB has reached fair share and the freelist is full,
		// additional 16 KiB releases must not thrash/evict peer classes.
		for i := 0; i < 4; i++ {
			releasePrefetchOverflowBuf(make([]byte, 0, midCap), 0)
			assertFreelistInvariants("extra 16 KiB release above fair share")
		}
		iteratorOverflowFreelist.mu.Lock()
		coldBytesAfterExtra := iteratorOverflowFreelist.classBytes[iteratorOverflowClassIndex(coldCap)]
		iteratorOverflowFreelist.mu.Unlock()
		if coldBytesAfterExtra != coldBytesBeforeExtra {
			t.Fatalf("class at/above fair share evicted peer class: coldBytes %d -> %d", coldBytesBeforeExtra, coldBytesAfterExtra)
		}

		// Switching again to 2 KiB buffers when full must also evict from the
		// largest over-share donor and reuse the admitted 2 KiB buffer.
		const smallCap = 2 << 10
		smallBuf := make([]byte, smallCap)
		smallPtr := &smallBuf[0]
		releasePrefetchOverflowBuf(smallBuf, smallCap)
		assertFreelistInvariants("after releasing 2 KiB into full freelist")

		reusedSmall := acquirePrefetchOverflowBuf(smallCap)
		if cap(reusedSmall) != smallCap || len(reusedSmall) != 0 {
			t.Fatalf("reused 2 KiB len=%d cap=%d want 0, %d", len(reusedSmall), cap(reusedSmall), smallCap)
		}
		if &reusedSmall[:smallCap][0] != smallPtr {
			t.Fatalf("2 KiB buffer was not admitted/reused after cold saturation")
		}
		assertFreelistInvariants("after re-acquiring 2 KiB")

		drainIteratorOverflowFreelist()
		assertFreelistInvariants("after drain")
		if got := iteratorOverflowFreelistIdleBytes(); got != 0 {
			t.Fatalf("drain left idleBytes=%d want 0", got)
		}
	})

	t.Run("Reopen32x16KiBReusesTrimmedBuffersViaFreelist", func(t *testing.T) {
		drainIteratorOverflowFreelist()
		defer drainIteratorOverflowFreelist()

		// 3 groups of 32 x 16 KiB values:
		// - group 0 probes 1 overflow buffer (16 KiB)
		// - group 1 expands to 32 x 16 KiB (512 KiB live)
		// - Close() retains 16 x 16 KiB (256 KiB per-iterator pool budget) and
		//   releases the remaining 16 x 16 KiB (256 KiB) into the freelist!
		groups := [][]int{
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 16<<10),
		}
		tr, _, expected, cleanup := buildOverflowPoolTestTree(t, groups, false)
		defer cleanup()

		scanAll := func() {
			it := tr.Iterator(nil, nil)
			idx := 0
			for it.Valid() {
				got := it.UnsafeValue()
				if !bytes.Equal(got, expected[idx]) {
					_ = it.Close()
					t.Fatalf("entry %d mismatch", idx)
				}
				idx++
				it.Next()
			}
			if err := it.Error(); err != nil {
				_ = it.Close()
				t.Fatalf("iter err: %v", err)
			}
			if idx != len(expected) {
				_ = it.Close()
				t.Fatalf("scanned %d entries, want %d", idx, len(expected))
			}
			rawIt, ok := it.(*Iterator)
			if !ok {
				_ = it.Close()
				t.Fatalf("unexpected iterator type %T", it)
			}
			if err := it.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if rawIt.prefetchOverflowRetired != nil || rawIt.prefetchOverflowRetiredDirty != nil {
				t.Fatalf("Close did not nil retired slices before pool return")
			}
		}

		// Pass 1 populates per-iterator retained 256 KiB + releases trimmed 256 KiB to freelist.
		scanAll()
		idleAfter1 := iteratorOverflowFreelistIdleBytes()
		if idleAfter1 < 256<<10 || idleAfter1 > iteratorOverflowFreelistMaxIdleBytes {
			t.Fatalf("idleBytes after 1st close=%d want in [%d, %d]", idleAfter1, 256<<10, iteratorOverflowFreelistMaxIdleBytes)
		}

		// Repeated opens must reuse the trimmed freelist buffers cleanly without
		// unbounded idle growth.
		for pass := 0; pass < 4; pass++ {
			scanAll()
			if idle := iteratorOverflowFreelistIdleBytes(); idle == 0 || idle > iteratorOverflowFreelistMaxIdleBytes {
				t.Fatalf("pass %d idleBytes=%d out of bounds (0, %d]", pass, idle, iteratorOverflowFreelistMaxIdleBytes)
			}
		}
	})

	t.Run("MixedSizeIdleDropPreservesUnsafeValueAndSeekAliasing", func(t *testing.T) {
		drainIteratorOverflowFreelist()
		defer drainIteratorOverflowFreelist()

		// Large -> Large (expands to 32x16 KiB) -> Small -> Small (triggers
		// idle-drop at prefetchOverflowIdleBatches==2 while batch-3 UnsafeValue
		// views still alias the retired overflow buffers!) -> Large -> Large.
		groups := [][]int{
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 256),
			makeOverflowGroup(32, 256),
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 16<<10),
		}
		tr, keys, expected, cleanup := buildOverflowPoolTestTree(t, groups, true)
		defer cleanup()

		// 1. Full sequential scan across the idle-drop boundary and recovery.
		it := tr.Iterator(nil, nil)
		rawIt := it.(*Iterator)
		idx := 0
		sawRetired := false
		for it.Valid() {
			got := it.UnsafeValue()
			if len(rawIt.prefetchOverflowRetired) > 0 {
				sawRetired = true
			}
			if !bytes.Equal(got, expected[idx]) {
				_ = it.Close()
				t.Fatalf("mixed-size scan entry %d mismatch (got len=%d want len=%d)", idx, len(got), len(expected[idx]))
			}
			idx++
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			t.Fatalf("mixed-size iter err: %v", err)
		}
		if idx != len(expected) {
			_ = it.Close()
			t.Fatalf("scanned %d entries, want %d", idx, len(expected))
		}
		if !sawRetired {
			_ = it.Close()
			t.Fatal("expected idle-drop batch to defer overflow release via prefetchOverflowRetired")
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// 2. Seek(it.UnsafeValue()[:len(k)]) and Seek(it.UnsafeValue()) right
		// when currVal is backed by a retired overflow buffer!
		it2 := tr.Iterator(nil, nil)
		rawIt2 := it2.(*Iterator)
		seekTested := false
		idx = 0
		for it2.Valid() {
			val := it2.UnsafeValue()
			if !bytes.Equal(val, expected[idx]) {
				_ = it2.Close()
				t.Fatalf("pre-seek entry %d mismatch", idx)
			}
			if len(rawIt2.prefetchOverflowRetired) > 0 && !seekTested {
				seekTested = true
				targetKey := val[:len(keys[idx])]
				wantKey := append([]byte(nil), targetKey...)
				// Seek using a slice aliased into the retired overflow buffer!
				it2.Seek(targetKey)
				if !it2.Valid() || !bytes.Equal(it2.UnsafeKey(), wantKey) {
					_ = it2.Close()
					t.Fatalf("Seek(aliased retired UnsafeValue) landed on valid=%v key=%q want %q",
						it2.Valid(), it2.UnsafeKey(), wantKey)
				}
				if !bytes.Equal(it2.UnsafeValue(), expected[idx]) {
					_ = it2.Close()
					t.Fatalf("post-seek UnsafeValue mismatch at idx=%d", idx)
				}
				// Also verify Seek(full UnsafeValue()) does not crash or corrupt.
				fullVal := it2.UnsafeValue()
				it2.Seek(fullVal)
				break
			}
			idx++
			it2.Next()
		}
		if err := it2.Close(); err != nil {
			t.Fatalf("it2 Close: %v", err)
		}
		if !seekTested {
			t.Fatal("did not reach retired overflow buffer before Seek test")
		}
	})

	t.Run("OwnedIteratorCloseReleasesOverflowAndRetired", func(t *testing.T) {
		drainIteratorOverflowFreelist()
		defer drainIteratorOverflowFreelist()

		var ownedIt Iterator
		ownedIt.owned = true
		ownedIt.tree = &Tree{}
		ownedIt.prefetchOverflowBufs = [][]byte{
			make([]byte, 0, 16<<10),
			make([]byte, 0, 32<<10),
		}
		ownedIt.prefetchOverflowDirty = []int{4096, 8192}
		ownedIt.prefetchOverflowRetired = [][]byte{
			make([]byte, 0, 8<<10),
		}
		ownedIt.prefetchOverflowRetiredDirty = []int{1024}

		if err := ownedIt.Close(); err != nil {
			t.Fatalf("owned Close: %v", err)
		}
		wantBytes := (16 << 10) + (32 << 10) + (8 << 10)
		if got := iteratorOverflowFreelistIdleBytes(); got != wantBytes {
			t.Fatalf("owned Close idleBytes=%d want %d", got, wantBytes)
		}
	})

	t.Run("ConcurrentMixedSizeScansRaceFreeAndBounded", func(t *testing.T) {
		drainIteratorOverflowFreelist()
		defer drainIteratorOverflowFreelist()

		groups := [][]int{
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 16<<10),
			makeOverflowGroup(32, 256),
			makeOverflowGroup(32, 256),
			makeOverflowGroup(32, 32<<10),
			makeOverflowGroup(32, 32<<10),
		}
		tr, _, expected, cleanup := buildOverflowPoolTestTree(t, groups, false)
		defer cleanup()

		const workers = 8
		const loops = 6
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for l := 0; l < loops; l++ {
					it := tr.Iterator(nil, nil)
					idx := 0
					for it.Valid() {
						got := it.UnsafeValue()
						if !bytes.Equal(got, expected[idx]) {
							_ = it.Close()
							errCh <- fmt.Errorf("worker %d loop %d idx %d value mismatch", id, l, idx)
							return
						}
						idx++
						it.Next()
					}
					if err := it.Error(); err != nil {
						_ = it.Close()
						errCh <- err
						return
					}
					if err := it.Close(); err != nil {
						errCh <- err
						return
					}
					if idx != len(expected) {
						errCh <- fmt.Errorf("worker %d loop %d scanned %d want %d", id, l, idx, len(expected))
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		if got := iteratorOverflowFreelistIdleBytes(); got < 0 || got > iteratorOverflowFreelistMaxIdleBytes {
			t.Fatalf("concurrent idleBytes=%d out of [0, %d]", got, iteratorOverflowFreelistMaxIdleBytes)
		}
	})
}
