package caching

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func TestW15_NativeSemanticCapturePoolReuseAndDoubleClose(t *testing.T) {
	cache, backend := w13_4_openRefreshNativeCutFixtureTB(t)
	owner := cache.cow.txnOwner

	// 1. Pooled capture reuse across capture -> refresh -> commit/abort -> Release,
	//    verifying zero COWBudget/cut leak and unzeroed projectionMu reuse.
	// First verify refresh across a newly committed semantic cut, then take the
	// COWBudget baseline so the committed cut's own retained leases are excluded.
	cRefresh, err := cache.CapturePooledNativeSemanticState(owner)
	if err != nil {
		t.Fatalf("CapturePooledNativeSemanticState(refresh): %v", err)
	}
	seq := w13_4_commitNextSemanticCut(t, cache, backend, "k-w15-pooled-refresh")
	if err := cRefresh.BeginRefreshNativeCut(); err != nil {
		t.Fatalf("BeginRefreshNativeCut: %v", err)
	}
	if cRefresh.LogicalSequence() != seq {
		t.Fatalf("LogicalSequence=%d want %d", cRefresh.LogicalSequence(), seq)
	}
	cRefresh.CommitRefreshNativeCut()
	if err := cRefresh.Release(); err != nil {
		t.Fatalf("cRefresh.Release: %v", err)
	}

	cache.drainSemanticCleanup()
	preStats := cache.cow.budget.Stats()

	const rounds = 6
	for i := 0; i < rounds; i++ {
		c, err := cache.CapturePooledNativeSemanticState(owner)
		if err != nil {
			t.Fatalf("round %d CapturePooledNativeSemanticState: %v", i, err)
		}
		if err := c.BeginRefreshNativeCut(); err != nil {
			t.Fatalf("round %d no-op BeginRefreshNativeCut: %v", i, err)
		}
		c.AbortRefreshNativeCut()
		// Calling Close() followed by Close() followed by Release() must be safe.
		if i%2 == 0 {
			if err := c.Close(); err != nil {
				t.Fatalf("round %d first Close: %v", i, err)
			}
			if err := c.Close(); err != nil {
				t.Fatalf("round %d second Close: %v", i, err)
			}
		}
		if err := c.Release(); err != nil {
			t.Fatalf("round %d Release: %v", i, err)
		}
		// Sequential double Release with no intervening reuse must be a no-op.
		if err := c.Release(); err != nil {
			t.Fatalf("round %d second Release: %v", i, err)
		}
		if c.cut != nil || c.prevCut != nil || c.cache != nil || c.dictionary != nil || c.prevDict != nil || c.pooled.Load() {
			t.Fatalf("round %d Release left non-zero fields on pooled capture", i)
		}
	}

	cache.drainSemanticCleanup()
	if got := cache.cow.activeCuts.Load(); got != 1 {
		t.Fatalf("activeCuts after pooled capture rounds = %d, want 1", got)
	}
	if post := cache.cow.budget.Stats(); post.ExternalLeases != preStats.ExternalLeases || post.ExternalBytes != preStats.ExternalBytes {
		t.Fatalf("COWBudget leaked across pooled capture/refresh/release: before=%+v after=%+v", preStats, post)
	}

	// 2. Release() on a non-pooled capture from CaptureNativeSemanticState behaves
	//    like Close() and never puts it in nativeSemanticCapturePool.
	nonPooled, err := cache.CaptureNativeSemanticState(owner)
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	if nonPooled.pooled.Load() {
		t.Fatalf("expected non-pooled capture from CaptureNativeSemanticState")
	}
	if err := nonPooled.Release(); err != nil {
		t.Fatalf("nonPooled.Release: %v", err)
	}
	if err := nonPooled.Release(); err != nil {
		t.Fatalf("nonPooled second Release: %v", err)
	}

	// 3. Concurrent double-Close / BeginRefreshNativeCut / NativeCatalogProjection
	//    safety on CaptureNativeSemanticState alongside concurrent fresh captures.
	const workers = 4
	const iters = 32
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				c, cerr := cache.CaptureNativeSemanticState(owner)
				if cerr != nil {
					errCh <- cerr
					return
				}
				var inner sync.WaitGroup
				inner.Add(3)
				go func() {
					defer inner.Done()
					_ = c.Close()
				}()
				go func() {
					defer inner.Done()
					_ = c.Close()
				}()
				go func() {
					defer inner.Done()
					err := c.BeginRefreshNativeCut()
					if err != nil && !errors.Is(err, backenddb.ErrClosed) {
						errCh <- fmt.Errorf("unexpected BeginRefreshNativeCut err: %w", err)
					}
					_, perr := c.NativeCatalogProjection(nil)
					if perr != nil && !errors.Is(perr, backenddb.ErrClosed) && !errors.Is(perr, backenddb.ErrNativeSemanticUnsupported) {
						errCh <- fmt.Errorf("unexpected NativeCatalogProjection err: %w", perr)
					}
				}()
				inner.Wait()
				// Ensure the capture is definitely closed even if refresh raced before Close.
				_ = c.Close()
			}
		}()
	}
	go func() {
		wg.Wait()
		close(errCh)
	}()
	for err := range errCh {
		t.Error(err)
	}

	// 4. Pooled capture stays fast and zero-alloc on the capture struct itself.
	// Note: retainCut/AcquireExternalValue may still allocate 0 (fast path), so
	// just verify CapturePooledNativeSemanticState + Release runs strictly fewer
	// allocs than unpooled CaptureNativeSemanticState + Close (or <= 0 delta).
	pooledAllocs := testing.AllocsPerRun(200, func() {
		c, err := cache.CapturePooledNativeSemanticState(owner)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Release(); err != nil {
			t.Fatal(err)
		}
	})
	unpooledAllocs := testing.AllocsPerRun(200, func() {
		c, err := cache.CaptureNativeSemanticState(owner)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	})
	if pooledAllocs >= unpooledAllocs {
		t.Fatalf("expected pooled capture allocs (%.2f) < unpooled (%.2f)", pooledAllocs, unpooledAllocs)
	}
}

func TestW15_COWGenerationPreflightPoolReuse(t *testing.T) {
	releaseCOWGenerationPreflight(nil)
	pf := acquireCOWGenerationPreflight()
	pf.n = 7
	pf.pointers = 3
	pf.journalArena = 42
	pf.journalArenaErr = errors.New("sentinel")
	pf.allowPointers = true
	pf.valueLogEnabled = true
	pf.eligibleIdxs = []int{1, 2, 3}
	pf.useEligibleIdxs = true
	pf.built = true
	releaseCOWGenerationPreflight(pf)

	pf2 := acquireCOWGenerationPreflight()
	defer releaseCOWGenerationPreflight(pf2)
	if pf2.n != 0 || pf2.pointers != 0 || pf2.journalArena != 0 || pf2.journalArenaErr != nil ||
		pf2.allowPointers || pf2.valueLogEnabled || pf2.eligibleIdxs != nil || pf2.groups != nil ||
		pf2.useEligibleIdxs || pf2.built {
		t.Fatalf("reused cowGenerationPreflight was not cleared: %+v", *pf2)
	}

	// Verify real COW writeRegularLocked path under -race.
	cache, _ := w13_4_openRefreshNativeCutFixtureTB(t)
	const writers = 4
	const ops = 20
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				b := cache.NewBatchWithSize(1)
				k := []byte(fmt.Sprintf("w15-pf-%d-%d", id, i))
				v := []byte(fmt.Sprintf("val-%d-%d", id, i))
				if err := b.Set(k, v); err != nil {
					_ = b.Close()
					errCh <- err
					return
				}
				if err := b.Write(); err != nil {
					_ = b.Close()
					errCh <- err
					return
				}
				_ = b.Close()
			}
		}(w)
	}
	go func() {
		wg.Wait()
		close(errCh)
	}()
	for err := range errCh {
		t.Error(err)
	}
	for w := 0; w < writers; w++ {
		for i := 0; i < ops; i++ {
			k := []byte(fmt.Sprintf("w15-pf-%d-%d", w, i))
			want := fmt.Sprintf("val-%d-%d", w, i)
			got, err := cache.Get(k)
			if err != nil || string(got) != want {
				t.Fatalf("Get(%q) = (%q, %v), want %q", k, got, err, want)
			}
		}
	}
}

func BenchmarkW15_CaptureNativeSemanticState(b *testing.B) {
	cache, _ := w13_4_openRefreshNativeCutFixtureTB(b)
	owner := cache.cow.txnOwner
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, err := cache.CaptureNativeSemanticState(owner)
		if err != nil {
			b.Fatal(err)
		}
		if err := c.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_CapturePooledNativeSemanticState(b *testing.B) {
	cache, _ := w13_4_openRefreshNativeCutFixtureTB(b)
	owner := cache.cow.txnOwner
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, err := cache.CapturePooledNativeSemanticState(owner)
		if err != nil {
			b.Fatal(err)
		}
		if err := c.Release(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_COWWriteRegularPreflight(b *testing.B) {
	cache, _ := w13_4_openRefreshNativeCutFixtureTB(b)
	key := []byte("k-preflight")
	val := make([]byte, 32)
	val[0] = 1
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch := cache.NewBatchWithSize(1)
		val[1] = byte(i)
		if err := batch.Set(key, val); err != nil {
			b.Fatal(err)
		}
		if err := batch.Write(); err != nil {
			b.Fatal(fmt.Errorf("iter %d: %w", i, err))
		}
		if err := batch.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
