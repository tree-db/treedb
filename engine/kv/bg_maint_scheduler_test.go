package kv

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBgMaintScheduler_BandPriorityAndStrictFIFOWithinBand(t *testing.T) {
	var s maintScheduler

	holder := s.Acquire(maintBandConverged)
	if holder.Waited() {
		t.Fatal("expected first ticket to acquire immediately without waiting")
	}
	select {
	case <-holder.Ready():
	default:
		t.Fatal("expected holder.Ready() closed immediately")
	}

	type req struct {
		name string
		band maintBand
		t    *maintTicket
	}
	reqs := []req{
		{name: "b0-first", band: maintBandConverged},
		{name: "b1-first", band: maintBandModerate},
		{name: "b0-second", band: maintBandConverged},
		{name: "b2-first", band: maintBandBloated},
		{name: "b1-second", band: maintBandModerate},
		{name: "b2-second", band: maintBandBloated},
		{name: "b0-third", band: maintBandConverged},
	}
	for i := range reqs {
		reqs[i].t = s.Acquire(reqs[i].band)
		if !reqs[i].t.Waited() {
			t.Fatalf("req %s: expected Waited()=true while holder active", reqs[i].name)
		}
		select {
		case <-reqs[i].t.Ready():
			t.Fatalf("req %s: expected Ready() blocked while holder active", reqs[i].name)
		default:
		}
	}

	st := s.SnapshotStats()
	if st.ActivePasses != 1 || st.WaitingPasses != len(reqs) {
		t.Fatalf("unexpected stats while queued: %+v", st)
	}

	var mu sync.Mutex
	var order []string
	var wg sync.WaitGroup
	releaseStep := make(chan struct{})
	grantedStep := make(chan string, 1)

	for _, r := range reqs {
		r := r
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-r.t.Ready()
			mu.Lock()
			order = append(order, r.name)
			mu.Unlock()
			grantedStep <- r.name
			<-releaseStep
			r.t.Release()
		}()
	}

	wantOrder := []string{
		"b2-first",
		"b2-second",
		"b1-first",
		"b1-second",
		"b0-first",
		"b0-second",
		"b0-third",
	}

	holder.Release()
	for i, want := range wantOrder {
		select {
		case got := <-grantedStep:
			if got != want {
				t.Fatalf("grant %d: got %q, want %q", i, got, want)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for grant %d (%q)", i, want)
		}
		if s.ActivePasses() != 1 {
			t.Fatalf("grant %d (%s): expected ActivePasses=1, got %d", i, want, s.ActivePasses())
		}
		releaseStep <- struct{}{}
	}
	wg.Wait()

	final := s.SnapshotStats()
	if final.ActivePasses != 0 || final.WaitingPasses != 0 {
		t.Fatalf("expected clean idle scheduler after all releases, got %+v", final)
	}
	if final.GrantedTotal != uint64(1+len(reqs)) || final.WaitedTotal != uint64(len(reqs)) || final.CanceledTotal != 0 {
		t.Fatalf("unexpected final totals: %+v", final)
	}
}

func TestBgMaintScheduler_CancelQueuedAndConcurrentGrantRaceNeverLeaksSlot(t *testing.T) {
	s := newMaintScheduler(1)

	holder := s.Acquire(maintBandConverged)
	canceledMid := s.Acquire(maintBandBloated)
	survivor := s.Acquire(maintBandConverged)

	// Cancel the queued Band-2 ticket before holder releases.
	canceledMid.Cancel()
	canceledMid.Release() // idempotent

	if got := s.WaitingPasses(); got != 1 {
		t.Fatalf("expected 1 waiting ticket after cancel, got %d", got)
	}

	holder.Release()
	select {
	case <-survivor.Ready():
	case <-time.After(2 * time.Second):
		t.Fatal("survivor was not woken after canceled ticket was removed")
	}
	survivor.Release()
	survivor.Release() // idempotent

	// Stress concurrent Release() vs ctx cancellation in maintTicket.Wait() across
	// 500 rounds to prove no concurrency slot can ever be stranded.
	for round := 0; round < 500; round++ {
		h := s.Acquire(maintBandConverged)
		w1 := s.Acquire(maintBandModerate)
		w2 := s.Acquire(maintBandConverged)

		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := w1.Wait(ctx); err == nil {
				w1.Release()
			} else if !errors.Is(err, context.Canceled) {
				t.Errorf("unexpected Wait err: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			cancel()
		}()
		h.Release()
		wg.Wait()

		select {
		case <-w2.Ready():
		case <-time.After(2 * time.Second):
			t.Fatalf("round %d: w2 starved after concurrent grant/cancel race (stats=%+v)", round, s.SnapshotStats())
		}
		w2.Release()
		if s.ActivePasses() != 0 || s.WaitingPasses() != 0 {
			t.Fatalf("round %d: leaked scheduler state: %+v", round, s.SnapshotStats())
		}
	}
}

func TestBgMaintScheduler_SetMaxConcurrentPassesAndPromote(t *testing.T) {
	s := newMaintScheduler(1)

	h1 := s.Acquire(maintBandConverged)
	t0 := s.Acquire(maintBandConverged)
	tPromote := s.Acquire(maintBandConverged)
	t1 := s.Acquire(maintBandModerate)

	// Promote tPromote from Band 0 to Band 2 while queued.
	tPromote.Promote(maintBandBloated)
	if got := tPromote.Band(); got != maintBandBloated {
		t.Fatalf("expected promoted band=%d, got %d", maintBandBloated, got)
	}

	// Raising concurrency limit from 1 -> 3 must immediately dispatch tPromote (Band 2) and t1 (Band 1).
	s.SetMaxConcurrentPasses(3)
	if got := s.MaxConcurrentPasses(); got != 3 {
		t.Fatalf("expected MaxConcurrentPasses=3, got %d", got)
	}
	for _, item := range []struct {
		name string
		tk   *maintTicket
	}{
		{name: "tPromote", tk: tPromote},
		{name: "t1", tk: t1},
	} {
		select {
		case <-item.tk.Ready():
		default:
			t.Fatalf("expected %s immediately dispatched when limit raised to 3", item.name)
		}
	}
	select {
	case <-t0.Ready():
		t.Fatal("expected t0 still queued while 3 passes active")
	default:
	}

	// Lowering limit back to 1 must not dispatch t0 until active drops from 3 -> 0 (< 1).
	s.SetMaxConcurrentPasses(1)
	h1.Release()
	tPromote.Release()
	select {
	case <-t0.Ready():
		t.Fatal("expected t0 still waiting while 1 pass remains active under limit=1")
	default:
	}
	t1.Release()
	select {
	case <-t0.Ready():
	case <-time.After(time.Second):
		t.Fatal("expected t0 dispatched once active dropped below 1")
	}
	t0.Release()

	// Parallel contention sanity check: max concurrent active passes never exceeds limit.
	const limit = 2
	s.SetMaxConcurrentPasses(limit)
	var curActive, peakActive atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		band := maintBand(i % 3)
		wg.Add(1)
		go func(b maintBand) {
			defer wg.Done()
			tk := s.Acquire(b)
			defer tk.Release()
			<-tk.Ready()
			cur := curActive.Add(1)
			for {
				prev := peakActive.Load()
				if cur <= prev || peakActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			curActive.Add(-1)
		}(band)
	}
	wg.Wait()
	if got := peakActive.Load(); got > limit {
		t.Fatalf("peak concurrent passes=%d exceeded limit=%d", got, limit)
	}
}
