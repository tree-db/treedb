package pgwire

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
)

func TestW8_ActiveCtxReuseZeroAllocs(t *testing.T) {
	h := w6c2NewTestConnHandler("benchdb")
	defer h.resetReusableCancelSlots()

	// Warm both non-batch and implicit-batch slots once.
	ctx0, cancel0 := h.beginActiveCtxForBatch(false)
	_ = h.queryContext(ctx0)
	h.endActiveCtx(cancel0)

	bctx0, bcancel0 := h.beginActiveCtxForBatch(true)
	_ = h.queryContext(bctx0)
	h.endActiveCtx(bcancel0)

	if ctx0 == bctx0 {
		t.Fatal("expected distinct contexts for non-batch vs implicit-batch slots")
	}

	// Verify exact pointer reuse + 0 allocs/op on steady-state cycles.
	allocs := testing.AllocsPerRun(100, func() {
		ctx, cancel := h.beginActiveCtxForBatch(false)
		if ctx != ctx0 {
			t.Fatal("non-batch activeCtx was not reused")
		}
		w6c2BenchCtxSink = h.queryContext(ctx)
		h.endActiveCtx(cancel)
	})
	if allocs != 0 {
		t.Fatalf("steady-state beginActiveCtxForBatch(false) cycle allocs = %.1f, want 0", allocs)
	}

	h.inImplicitBatch = true
	allocsBatch := testing.AllocsPerRun(100, func() {
		ctx, cancel := h.beginActiveCtxForBatch(true)
		if ctx != bctx0 {
			t.Fatal("implicit-batch activeCtx was not reused")
		}
		w6c2BenchCtxSink = h.queryContext(ctx)
		h.endActiveCtx(cancel)
	})
	if allocsBatch != 0 {
		t.Fatalf("steady-state beginActiveCtxForBatch(true) cycle allocs = %.1f, want 0", allocsBatch)
	}
}

func TestW8_ActiveCtxCancelInFlightIdleAndRecovery(t *testing.T) {
	h := w6c2NewTestConnHandler("testdb")
	defer h.resetReusableCancelSlots()

	for _, implicitBatch := range []bool{false, true} {
		// 1. Idle cancel must be a no-op and must not pre-cancel next statement.
		ctx1, cancel1 := h.beginActiveCtxForBatch(implicitBatch)
		h.endActiveCtx(cancel1)
		h.cancelActiveQuery()
		if ctx1.Err() != nil {
			t.Fatalf("implicitBatch=%v: idle cancelActiveQuery canceled reusable ctx: %v", implicitBatch, ctx1.Err())
		}

		// 2. Active cancel must cancel in-flight ctx, clear slot on endActiveCtx,
		// and yield a fresh live ctx for the next statement.
		ctx2, cancel2 := h.beginActiveCtxForBatch(implicitBatch)
		if ctx2 != ctx1 {
			t.Fatalf("implicitBatch=%v: expected reuse after idle cancel", implicitBatch)
		}
		h.cancelActiveQuery()
		if ctx2.Err() != context.Canceled {
			t.Fatalf("implicitBatch=%v: active cancelActiveQuery err = %v, want context.Canceled", implicitBatch, ctx2.Err())
		}
		h.endActiveCtx(cancel2)

		ctx3, cancel3 := h.beginActiveCtxForBatch(implicitBatch)
		if ctx3 == ctx2 {
			t.Fatalf("implicitBatch=%v: expected fresh ctx after cancel", implicitBatch)
		}
		if ctx3.Err() != nil {
			t.Fatalf("implicitBatch=%v: fresh ctx after cancel already has err %v", implicitBatch, ctx3.Err())
		}
		h.endActiveCtx(cancel3)
	}
}

func TestW8_ActiveCtxDBChangeAndCleanupCancelOld(t *testing.T) {
	h := w6c2NewTestConnHandler("db_alpha")

	ctxA, cancelA := h.beginActiveCtxForBatch(false)
	h.endActiveCtx(cancelA)
	bctxA, bcancelA := h.beginActiveCtxForBatch(true)
	h.endActiveCtx(bcancelA)

	// Switching database name must cancel old connection-scoped slots cleanly.
	h.dbName = "db_beta"
	ctxB, cancelB := h.beginActiveCtxForBatch(false)
	h.endActiveCtx(cancelB)

	if ctxA.Err() != context.Canceled {
		t.Fatalf("old non-batch ctx not canceled on dbName change: %v", ctxA.Err())
	}
	if bctxA.Err() != context.Canceled {
		t.Fatalf("old batch ctx not canceled on dbName change: %v", bctxA.Err())
	}
	if ctxB.Err() != nil {
		t.Fatalf("new db_beta ctx unexpectedly canceled: %v", ctxB.Err())
	}

	// cleanup() must cancel all live slots so zero WithCancel children leak.
	h.cleanup()
	if ctxB.Err() != context.Canceled {
		t.Fatalf("ctxB not canceled on cleanup(): %v", ctxB.Err())
	}
}

func TestW8_ActiveCtxConcurrentCancelRace(t *testing.T) {
	h := w6c2NewTestConnHandler("racedb")
	defer h.resetReusableCancelSlots()

	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			h.cancelActiveQuery()
		}
	}()

	for i := 0; i < 2000; i++ {
		ctx, cancel := h.beginActiveCtxForBatch(i%2 == 1)
		_ = ctx.Err()
		_ = h.queryContext(ctx)
		h.endActiveCtx(cancel)
	}
	stop.Store(true)
	wg.Wait()

	// After concurrent cancellations cease, the next statement must get a clean live ctx.
	ctx, cancel := h.beginActiveCtxForBatch(false)
	defer h.endActiveCtx(cancel)
	if ctx.Err() != nil {
		t.Fatalf("post-race fresh statement got canceled ctx: %v", ctx.Err())
	}
}

func BenchmarkW8_ActiveCtxLifecycle(b *testing.B) {
	h := w6c2NewTestConnHandler("benchdb")
	defer h.resetReusableCancelSlots()
	ctx, cancel := h.beginActiveCtxForBatch(false)
	_ = h.queryContext(ctx)
	h.endActiveCtx(cancel)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c, fn := h.beginActiveCtxForBatch(false)
		w6c2BenchCtxSink = h.queryContext(c)
		h.endActiveCtx(fn)
	}
}
