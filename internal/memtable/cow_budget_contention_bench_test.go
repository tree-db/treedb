package memtable

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCOWBudgetFastResizeConcurrencyAndInvariants(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	base := b.Stats()

	l, err := b.AcquireExternal(128)
	if err != nil {
		t.Fatal(err)
	}
	if cowLeaseEpochOf(atomic.LoadUint32(&l.state)) == 0 {
		t.Fatalf("expected fast-path lease, got epoch=0")
	}
	initEpoch := cowLeaseEpochOf(atomic.LoadUint32(&l.state))
	initCharge := l.charge

	// No-op Resize keeps lease on its fast shard.
	if err := l.Resize(128); err != nil {
		t.Fatalf("noop Resize: %v", err)
	}
	if cur := atomic.LoadUint32(&l.state); cowLeaseEpochOf(cur) != initEpoch || l.charge != initCharge || cowLeaseStateOf(cur) != cowLeaseStateOpen {
		t.Fatalf("noop Resize promoted or altered fast lease: epoch=%d state=%d charge=%d", cowLeaseEpochOf(cur), cowLeaseStateOf(cur), l.charge)
	}

	// Small grow stays on fast shard and updates stats & PeakBytes.
	if err := l.Resize(2048); err != nil {
		t.Fatalf("small grow Resize: %v", err)
	}
	if cowLeaseStateOf(atomic.LoadUint32(&l.state)) != cowLeaseStateOpen {
		t.Fatalf("small grow Resize promoted fast lease: state=%d", cowLeaseStateOf(atomic.LoadUint32(&l.state)))
	}
	afterGrow := b.Stats()
	if afterGrow.ExternalBytes-base.ExternalBytes != l.charge || afterGrow.PeakBytes < afterGrow.TotalBytes {
		t.Fatalf("unexpected stats after grow: base=%+v after=%+v charge=%d", base, afterGrow, l.charge)
	}

	// Small shrink stays on fast shard and refunds exact delta.
	if err := l.Resize(256); err != nil {
		t.Fatalf("small shrink Resize: %v", err)
	}
	if cowLeaseStateOf(atomic.LoadUint32(&l.state)) != cowLeaseStateOpen {
		t.Fatalf("small shrink Resize promoted fast lease: state=%d", cowLeaseStateOf(atomic.LoadUint32(&l.state)))
	}
	afterShrink := b.Stats()
	if afterShrink.ExternalBytes-base.ExternalBytes != l.charge || afterShrink.PeakBytes < afterGrow.PeakBytes {
		t.Fatalf("unexpected stats after shrink: grow=%+v shrink=%+v charge=%d", afterGrow, afterShrink, l.charge)
	}

	// Grow past fast-shard maxLease falls back to b.mu and promotes cleanly.
	if err := l.Resize(b.fastExt.maxLease + 4096); err != nil {
		t.Fatalf("large grow Resize: %v", err)
	}
	if cowLeaseStateOf(atomic.LoadUint32(&l.state)) != cowLeaseStateLocked {
		t.Fatalf("large grow Resize did not promote lease: state=%d", cowLeaseStateOf(atomic.LoadUint32(&l.state)))
	}
	l.Close()

	// Concurrent Resize + Close + Stats race stress.
	var wg sync.WaitGroup
	errCh := make(chan error, 32)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				lease, err := b.AcquireExternal(128)
				if err != nil {
					errCh <- err
					return
				}
				if (id+i)%3 == 0 {
					var cwg sync.WaitGroup
					cwg.Add(1)
					go func() {
						defer cwg.Done()
						lease.Close()
					}()
					_ = lease.Resize(512)
					_ = lease.Resize(64)
					lease.Close()
					cwg.Wait()
					continue
				}
				if err := lease.Resize(512); err != nil {
					lease.Close()
					errCh <- err
					return
				}
				if i%17 == 0 {
					_ = b.Stats()
				}
				if err := lease.Resize(128); err != nil {
					lease.Close()
					errCh <- err
					return
				}
				lease.Close()
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	after := b.Stats()
	if after.TotalBytes != base.TotalBytes || after.ReservedBytes != base.ReservedBytes ||
		after.ExternalBytes != base.ExternalBytes || after.ExternalLeases != base.ExternalLeases {
		t.Fatalf("accounting drift after concurrent Resize/Close: base=%+v after=%+v", base, after)
	}

	// Hold a fast lease across b.Close(): grow fails with ErrCOWClosed, shrink succeeds.
	held, err := b.AcquireExternal(1024)
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
	if err := held.Resize(2048); !errors.Is(err, ErrCOWClosed) {
		t.Fatalf("Resize grow after Close err=%v, want ErrCOWClosed", err)
	}
	if err := held.Resize(64); err != nil {
		t.Fatalf("Resize shrink after Close err=%v, want nil", err)
	}
	held.Close()
	if got := b.Stats(); got.TotalBytes != 0 || got.ExternalLeases != 0 || got.ControlBytes != 0 {
		t.Fatalf("leaked budget stats after Close: %+v", got)
	}
}

func BenchmarkCOWBudgetParallelResizeAndClose(b *testing.B) {
	budget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()

	b.Run("NoopResize", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternal(128)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Resize(128); err != nil {
					l.Close()
					b.Fatal(err)
				}
				l.Close()
			}
		})
	})

	b.Run("GrowShrinkSmall", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				l, err := budget.AcquireExternal(128)
				if err != nil {
					b.Fatal(err)
				}
				if err := l.Resize(512); err != nil {
					l.Close()
					b.Fatal(err)
				}
				if err := l.Resize(256); err != nil {
					l.Close()
					b.Fatal(err)
				}
				l.Close()
			}
		})
	})

	b.Run("MixedChurn", func(b *testing.B) {
		var seq atomic.Uint64
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			id := seq.Add(1)
			i := id
			for pb.Next() {
				i++
				if i%3 == 0 {
					v, err := budget.AcquireExternalValue(256)
					if err != nil {
						b.Fatal(err)
					}
					v.Close()
					continue
				}
				l, err := budget.AcquireExternal(128)
				if err != nil {
					b.Fatal(err)
				}
				if i%2 == 0 {
					if err := l.Resize(512); err != nil {
						l.Close()
						b.Fatal(err)
					}
					if err := l.Resize(256); err != nil {
						l.Close()
						b.Fatal(err)
					}
				}
				l.Close()
			}
		})
	})
}
