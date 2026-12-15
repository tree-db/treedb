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

	// Measure the very first post-GC acquire directly so sync.Pool eviction
	// cannot hide behind a warm-up call.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	p2 := getOuterLeafBuildPage()
	runtime.ReadMemStats(&after)
	defer putOuterLeafBuildPage(p2)

	if after.Mallocs-before.Mallocs != 0 {
		t.Fatalf("first post-GC getOuterLeafBuildPage() mallocs=%d, want 0", after.Mallocs-before.Mallocs)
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
