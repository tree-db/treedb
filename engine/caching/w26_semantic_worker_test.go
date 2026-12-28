package caching

import (
	"context"
	"testing"
	"time"
)

func TestW26_SemanticCleanupWorkerDrainsWhileFlushMuHeld(t *testing.T) {
	cache, _ := w13_4_openRefreshNativeCutFixtureTB(t)
	if cache.semanticWakeCh == nil {
		t.Fatal("expected dedicated semanticWakeCh on COW DB")
	}
	if cache.cow.flushWake != cache.semanticWakeCh {
		t.Fatal("expected cow.flushWake to point to dedicated semanticWakeCh")
	}
	if cache.semanticWakeCh == cache.flushCh {
		t.Fatal("expected semanticWakeCh to be distinct from flushCh")
	}
	if err := cache.JoinNativeSemanticCleanupForTest(); err != nil {
		t.Fatalf("initial JoinNativeSemanticCleanupForTest: %v", err)
	}

	// Block flushLoop on flushMu inside flushAll(false) to prove semantic
	// cleanup drains independently of disk checkpoints/flushes.
	cache.flushMu.Lock()
	flushUnlocked := false
	defer func() {
		if !flushUnlocked {
			cache.flushMu.Unlock()
		}
	}()

	cache.flushRequested.Store(true)
	select {
	case cache.flushCh <- struct{}{}:
	default:
	}

	deadline := time.Now().Add(2 * time.Second)
	for cache.flushRequested.Load() {
		if time.Now().After(deadline) {
			t.Fatal("flushLoop did not consume flush request")
		}
		time.Sleep(time.Millisecond)
	}

	first := newTestSemanticState(nil)
	cache.cow.semanticMu.Lock()
	cache.cow.enqueueSemanticLocked(first.Release())
	cache.cow.semanticMu.Unlock()
	cache.cow.wakeSemanticCleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := cache.joinSemanticCleanupFrontierContext(ctx); err != nil {
		t.Fatalf("semantic cleanup failed to drain while flushMu was held: %v", err)
	}
	if first.calls != 1 || first.resource != nil {
		t.Fatalf("unexpected cleanup state while flushMu held: calls=%d resource=%v", first.calls, first.resource)
	}

	// Release flushMu so flushLoop exits cleanly on teardown.
	cache.flushMu.Unlock()
	flushUnlocked = true
}

func TestW26_SemanticCleanupWorkerCloseZeroAndHeldCuts(t *testing.T) {
	t.Run("zero_held_cuts", func(t *testing.T) {
		cache, _ := w13_4_openRefreshNativeCutFixtureTB(t)
		pending := newTestSemanticState(nil)
		cache.cow.semanticMu.Lock()
		cache.cow.enqueueSemanticLocked(pending.Release())
		cache.cow.semanticMu.Unlock()

		if err := cache.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		cache.cow.semanticMu.Lock()
		stopped := cache.cow.semanticStopped
		leaseNil := cache.cow.lease == nil
		cache.cow.semanticMu.Unlock()

		if got := cache.cow.activeCuts.Load(); got != 0 {
			t.Fatalf("activeCuts after Close = %d, want 0", got)
		}
		if !stopped || !leaseNil {
			t.Fatalf("expected terminal shutdown after Close with zero cuts: stopped=%v leaseNil=%v", stopped, leaseNil)
		}
		if pending.calls != 1 || pending.resource != nil {
			t.Fatalf("pending semantic cleanup not drained on Close: calls=%d resource=%v", pending.calls, pending.resource)
		}
	})

	t.Run("user_held_cut_handoff", func(t *testing.T) {
		cache, _ := w13_4_openRefreshNativeCutFixtureTB(t)
		capture, err := cache.CaptureNativeSemanticState(cache.cow.txnOwner)
		if err != nil {
			t.Fatalf("CaptureNativeSemanticState: %v", err)
		}
		captureClosed := false
		defer func() {
			if !captureClosed {
				_ = capture.Close()
			}
		}()

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- cache.Close()
		}()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close with held cut: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close blocked waiting on user-held cut")
		}

		if got := cache.cow.activeCuts.Load(); got != 1 {
			t.Fatalf("activeCuts with held cut after Close = %d, want 1", got)
		}
		cache.cow.semanticMu.Lock()
		stoppedBefore := cache.cow.semanticStopped
		leaseBefore := cache.cow.lease
		cache.cow.semanticMu.Unlock()
		if stoppedBefore || leaseBefore == nil {
			t.Fatalf("semantic worker terminated before user-held cut released: stopped=%v leaseNil=%v", stoppedBefore, leaseBefore == nil)
		}

		if err := capture.Close(); err != nil {
			t.Fatalf("capture.Close: %v", err)
		}
		captureClosed = true

		if got := cache.cow.activeCuts.Load(); got != 0 {
			t.Fatalf("activeCuts after capture.Close = %d, want 0", got)
		}

		deadline := time.Now().Add(5 * time.Second)
		for {
			cache.cow.semanticMu.Lock()
			stopped := cache.cow.semanticStopped
			leaseNil := cache.cow.lease == nil
			cache.cow.semanticMu.Unlock()
			if stopped && leaseNil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("semantic worker did not complete terminal handoff after last cut release: stopped=%v leaseNil=%v", stopped, leaseNil)
			}
			time.Sleep(time.Millisecond)
		}
	})
}
