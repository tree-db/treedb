package zipper

import (
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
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
