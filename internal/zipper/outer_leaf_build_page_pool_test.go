package zipper

import (
	"fmt"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
)

func TestOuterLeafBuildPagePool_ZeroAllocAcrossGC(t *testing.T) {
	ReleaseQuiescentOuterLeafBuildPages()
	t.Cleanup(func() { ReleaseQuiescentOuterLeafBuildPages() })

	p := getOuterLeafBuildPage()
	p.buf[0] = 0xAA
	p.buf[page.PageSize-1] = 0x55
	putOuterLeafBuildPage(p)

	if got := OuterLeafBuildPageStrongRetainedBytes(); got != page.PageSize {
		t.Fatalf("retained bytes=%d, want %d", got, page.PageSize)
	}

	runtime.GC()
	runtime.GC()

	// Verify the very first post-GC acquire returns the exact strong-retained
	// page (pointer identity + freelist drain) rather than using process-wide
	// runtime.ReadMemStats Mallocs, which flakes on unrelated background
	// goroutine allocations.
	p2 := getOuterLeafBuildPage()
	defer putOuterLeafBuildPage(p2)

	if p2 != p {
		t.Fatalf("first post-GC getOuterLeafBuildPage() returned %p, want reused %p", p2, p)
	}
	if got := OuterLeafBuildPageStrongRetainedBytes(); got != 0 {
		t.Fatalf("post-acquire retained bytes=%d, want 0", got)
	}
	if p2.buf[0] != 0 || p2.buf[page.PageSize-1] != 0 {
		t.Fatalf("reused page not zeroed: first=%x last=%x", p2.buf[0], p2.buf[page.PageSize-1])
	}
}

func TestOuterLeafBuildPagePool_BoundedCapAndQuiescentDrain(t *testing.T) {
	ReleaseQuiescentOuterLeafBuildPages()
	t.Cleanup(func() { ReleaseQuiescentOuterLeafBuildPages() })

	maxPages := outerLeafBuildPageStrongShards * outerLeafBuildPageStrongShardMaxPages
	maxBytes := int64(maxPages) * page.PageSize
	total := 2 * maxPages

	pages := make([]*outerLeafBuildPage, total)
	for i := range pages {
		pages[i] = &outerLeafBuildPage{}
	}
	for _, p := range pages {
		putOuterLeafBuildPage(p)
	}

	retained := OuterLeafBuildPageStrongRetainedBytes()
	if retained <= 0 {
		t.Fatalf("expected non-zero strong retained bytes, got %d", retained)
	}
	if retained > maxBytes {
		t.Fatalf("retained bytes=%d exceeds cap=%d", retained, maxBytes)
	}

	drained := ReleaseQuiescentOuterLeafBuildPages()
	if drained != retained {
		t.Fatalf("drained bytes=%d, want %d", drained, retained)
	}
	if got := OuterLeafBuildPageStrongRetainedBytes(); got != 0 {
		t.Fatalf("expected 0 retained bytes after quiescent drain, got %d", got)
	}
}

func TestOuterLeafBuildPagePool_ConcurrentStress(t *testing.T) {
	ReleaseQuiescentOuterLeafBuildPages()
	t.Cleanup(func() { ReleaseQuiescentOuterLeafBuildPages() })

	var wg sync.WaitGroup
	const workers = 8
	const iters = 256
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(id byte) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				p := getOuterLeafBuildPage()
				if p.buf[0] != 0 || p.buf[page.PageSize-1] != 0 {
					t.Errorf("worker %d iter %d: reused page not zeroed", id, i)
					putOuterLeafBuildPage(p)
					return
				}
				p.buf[0] = id + 1
				p.buf[page.PageSize-1] = id + 2
				putOuterLeafBuildPage(p)
			}
		}(byte(w))
	}
	wg.Wait()
}

type recordingChunkedLeafPageLog struct {
	mu          sync.Mutex
	batchSizes  []int
	emittedRefs []page.ChildRef
	nextOffset  uint64
}

func (l *recordingChunkedLeafPageLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.batchSizes = append(l.batchSizes, 1)
	l.nextOffset += page.PageSize
	ptr := page.LeafLogPtr{FileID: 7, Offset: l.nextOffset}
	l.emittedRefs = append(l.emittedRefs, page.LeafLogChildRef(ptr))
	return ptr, nil
}

func (l *recordingChunkedLeafPageLog) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.batchSizes = append(l.batchSizes, len(leafPages))
	out := make([]page.LeafLogPtr, len(leafPages))
	for i := range leafPages {
		l.nextOffset += page.PageSize
		ptr := page.LeafLogPtr{FileID: 7, Offset: l.nextOffset}
		out[i] = ptr
		l.emittedRefs = append(l.emittedRefs, page.LeafLogChildRef(ptr))
	}
	return out, nil
}

func TestOuterLeafPersistChunking_MergeLeafAndBuildPureNewLeaves(t *testing.T) {
	// Generate enough 256-byte entries to force >200 outer-leaf splits (>3 chunks of 64).
	const numOps = 3500
	val := make([]byte, 256)
	for i := range val {
		val[i] = byte(i)
	}
	ops := make([]batch.Entry, numOps)
	for i := 0; i < numOps; i++ {
		ops[i] = batch.Entry{
			Type:  batch.OpPut,
			Key:   []byte(fmt.Sprintf("chunk-test-key-%08d", i)),
			Value: val,
		}
	}

	assertChunked := func(t *testing.T, log *recordingChunkedLeafPageLog, scratch *mergeScratch, firstRef page.ChildRef, splits []Split) {
		t.Helper()
		totalPages := 1 + len(splits)
		if totalPages < mergePendingLeafPersistFlushChunk*3 {
			t.Fatalf("expected >= %d total outer-leaf pages to test multi-chunk flushing, got %d", mergePendingLeafPersistFlushChunk*3, totalPages)
		}
		if len(log.batchSizes) < 3 {
			t.Fatalf("expected >= 3 chunked batch persist calls, got %d (%v)", len(log.batchSizes), log.batchSizes)
		}
		for i, sz := range log.batchSizes {
			if sz > mergePendingLeafPersistFlushChunk {
				t.Fatalf("batch[%d] persisted %d pages, exceeds chunk cap %d", i, sz, mergePendingLeafPersistFlushChunk)
			}
		}
		if len(log.emittedRefs) != totalPages {
			t.Fatalf("emitted refs=%d, want %d", len(log.emittedRefs), totalPages)
		}
		if firstRef != log.emittedRefs[0] {
			t.Fatalf("firstRef=%+v, want %+v", firstRef, log.emittedRefs[0])
		}
		for i, sp := range splits {
			if sp.Ref != log.emittedRefs[i+1] {
				t.Fatalf("splits[%d].Ref=%+v, want %+v", i, sp.Ref, log.emittedRefs[i+1])
			}
		}
		scratch.mu.Lock()
		retained := len(scratch.outerLeafBuildPages)
		scratch.mu.Unlock()
		if retained > mergePendingLeafPersistFlushChunk+2 {
			t.Fatalf("scratch retained %d outer-leaf build pages, want <= %d (chunked recycling failed)", retained, mergePendingLeafPersistFlushChunk+2)
		}
	}

	t.Run("mergeLeaf", func(t *testing.T) {
		log := &recordingChunkedLeafPageLog{}
		z := &Zipper{
			outerLeavesInValueLog: true,
			leafPageLog:           log,
			leafPrefixCompression: true,
			indexColumnarLeaves:   true,
		}
		var oldBuf [page.PageSize]byte
		oldBuilder := node.NewBuilderWithOptions(oldBuf[:], page.PageTypeLeaf, node.BuilderOptions{
			LeafPrefixCompression: true,
			LeafColumnar:          true,
		})
		oldNode := oldBuilder.Finish()
		var newBuf [page.PageSize]byte
		newBuilder := node.NewBuilderWithOptions(newBuf[:], page.PageTypeLeaf, node.BuilderOptions{
			LeafPrefixCompression: true,
			LeafColumnar:          true,
		})
		scratch := &mergeScratch{}
		metrics := &adaptive.Metrics{}
		rootRef, splits, err := z.mergeLeaf(oldNode, newBuilder, ops, nil, metrics, scratch, true, false, applyRunConfig{})
		if err != nil {
			t.Fatalf("mergeLeaf: %v", err)
		}
		assertChunked(t, log, scratch, rootRef, splits)
	})

	t.Run("buildPureNewLeaves", func(t *testing.T) {
		log := &recordingChunkedLeafPageLog{}
		z := &Zipper{
			outerLeavesInValueLog: true,
			leafPageLog:           log,
			leafPrefixCompression: true,
			indexColumnarLeaves:   true,
		}
		scratch := &mergeScratch{}
		metrics := &adaptive.Metrics{}
		firstRef, splits, err := z.buildPureNewLeaves(ops, false, metrics, scratch, applyRunConfig{})
		if err != nil {
			t.Fatalf("buildPureNewLeaves: %v", err)
		}
		assertChunked(t, log, scratch, firstRef, splits)
	})
}

func TestMergeScratch_ReleaseTransientBuildBuffersAndOverflowDrop(t *testing.T) {
	ReleaseQuiescentOuterLeafBuildPages()
	t.Cleanup(func() { ReleaseQuiescentOuterLeafBuildPages() })

	t.Run("releaseTransientBuildBuffers_preserves_split_arenas", func(t *testing.T) {
		ReleaseQuiescentOuterLeafBuildPages()
		s := newMergeScratch()
		key := s.cloneSplitKey([]byte("preserved-split-key"))
		seg := newMergeSplitSegment(s)
		splits := seg.append(Split{Key: key})

		const count = 8
		pages := make([]*outerLeafBuildPage, count)
		for i := range pages {
			pages[i] = s.acquireOuterLeafBuildPage()
		}
		for _, p := range pages {
			s.releaseOuterLeafBuildPage(p)
		}
		if got := OuterLeafBuildPageStrongRetainedBytes(); got != 0 {
			t.Fatalf("expected pages held in scratch before releaseTransientBuildBuffers, got strong=%d", got)
		}

		s.releaseTransientBuildBuffers()

		wantBytes := int64(count) * page.PageSize
		if got := OuterLeafBuildPageStrongRetainedBytes(); got != wantBytes {
			t.Fatalf("strong retained bytes=%d, want %d", got, wantBytes)
		}
		if len(s.outerLeafBuildPages) != 0 {
			t.Fatalf("expected scratch outerLeafBuildPages cleared, got %d", len(s.outerLeafBuildPages))
		}
		if string(splits[0].Key) != "preserved-split-key" {
			t.Fatalf("split key corrupted: %q", splits[0].Key)
		}
	})

	t.Run("releaseApplyScratch_overflow_returns_pages_to_strong_pool", func(t *testing.T) {
		ReleaseQuiescentOuterLeafBuildPages()
		z := &Zipper{}
		total := applyScratchKeep + 4
		scratches := make([]*mergeScratch, total)
		for i := range scratches {
			s := newMergeScratch()
			p := s.acquireOuterLeafBuildPage()
			s.releaseOuterLeafBuildPage(p)
			scratches[i] = s
		}
		for _, s := range scratches {
			z.releaseApplyScratch(s)
		}
		// applyScratchKeep go into cache.free and 1 into cache.single; the remaining
		// 3 overflow scratches must return their build pages to the strong pool.
		wantOverflow := int64(total-(applyScratchKeep+1)) * page.PageSize
		if got := OuterLeafBuildPageStrongRetainedBytes(); got != wantOverflow {
			t.Fatalf("overflow strong retained bytes=%d, want %d", got, wantOverflow)
		}
	})

	t.Run("reset_oversized_slice_returns_excess_and_preserves_kept", func(t *testing.T) {
		ReleaseQuiescentOuterLeafBuildPages()
		s := newMergeScratch()
		extraCount := 6
		total := mergeOuterLeafPageKeepCap + extraCount
		s.outerLeafBuildPages = make([]*outerLeafBuildPage, total, total+16)
		for i := range s.outerLeafBuildPages {
			s.outerLeafBuildPages[i] = &outerLeafBuildPage{}
		}
		s.reset()
		if len(s.outerLeafBuildPages) != mergeOuterLeafPageKeepCap {
			t.Fatalf("retained in scratch=%d, want %d", len(s.outerLeafBuildPages), mergeOuterLeafPageKeepCap)
		}
		if cap(s.outerLeafBuildPages) > mergeOuterLeafPageKeepCap {
			t.Fatalf("scratch cap=%d, want <= %d", cap(s.outerLeafBuildPages), mergeOuterLeafPageKeepCap)
		}
		wantExtraBytes := int64(extraCount) * page.PageSize
		if got := OuterLeafBuildPageStrongRetainedBytes(); got != wantExtraBytes {
			t.Fatalf("excess strong retained bytes=%d, want %d", got, wantExtraBytes)
		}
	})
}
