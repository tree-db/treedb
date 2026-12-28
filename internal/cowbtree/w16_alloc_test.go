package cowbtree

import (
	"errors"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func w16RaceEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "-race" && s.Value == "true" {
			return true
		}
	}
	return false
}

type w16Lease struct {
	charge  uint64
	closed  atomic.Int64
	onClose func()
}

func (l *w16Lease) Close() {
	if l.onClose != nil {
		l.onClose()
	}
	l.closed.Add(1)
}

func TestW16_OwnedMapSingleEntrySlab_SizeAndChargeUnchanged(t *testing.T) {
	// Tail padding holds poolKind without growing OwnedMapRefund.
	wantRefundSize := uintptr(32)
	if unsafe.Sizeof(uintptr(0)) == 4 {
		wantRefundSize = 16
	}
	if got := unsafe.Sizeof(OwnedMapRefund{}); got != wantRefundSize {
		t.Fatalf("sizeof(OwnedMapRefund) = %d, want %d", got, wantRefundSize)
	}
	entrySize := unsafe.Sizeof(ownedMapSingleEntrySlab[string, *ownedTestValue]{})
	leafSize := unsafe.Sizeof(ownedMapSingleLeafSlab[string, *ownedTestValue]{})
	if entrySize >= leafSize {
		t.Fatalf("expected ownedMapSingleEntrySlab (%d) < ownedMapSingleLeafSlab (%d)", entrySize, leafSize)
	}
	wantCharge := uint64(entrySize) + 256
	if got := ownedMapSingleEntryCharge[string, *ownedTestValue](); got != wantCharge {
		t.Fatalf("ownedMapSingleEntryCharge = %d, want %d", got, wantCharge)
	}

	// Steady-state len==1 replace should now achieve 0 allocs/op via pool reuse.
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Set("primary", &ownedTestValue{}); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if base.Release() {
			c, err := base.Finish()
			if err != nil {
				t.Fatalf("base.Finish: %v", err)
			}
			c.Complete()
		}
	}()

	// Warm the pool once.
	v := &ownedTestValue{}
	warm, err := base.SetSingle("primary", v, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	if warm.Release() {
		c, err := warm.Finish()
		if err != nil {
			t.Fatal(err)
		}
		c.Complete()
	}

	allocs := testing.AllocsPerRun(200, func() {
		m, err := base.SetSingle("primary", v, ownedTestLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		if m.Release() {
			c, err := m.Finish()
			if err != nil {
				t.Fatal(err)
			}
			c.Complete()
		}
	})
	if w16RaceEnabled() {
		// Go's race detector intentionally drops sync.Pool entries.
		if allocs > 1 {
			t.Fatalf("race steady-state SetSingle(len=1) allocs/op = %.2f, want <= 1", allocs)
		}
	} else if allocs != 0 {
		t.Fatalf("steady-state SetSingle(len=1) allocs/op = %.2f, want 0", allocs)
	}
}

func TestW16_OwnedMapSingleEntrySlab_RecycledStrictlyAfterLeaseClose(t *testing.T) {
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Set("k", &ownedTestValue{}); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if base.Release() {
			c, _ := base.Finish()
			c.Complete()
		}
	}()

	val := &ownedTestValue{}
	var capturedRefund *OwnedMapRefund
	var sawUsedDuringClose, sawPooledDuringClose bool
	var lease *w16Lease
	lease = &w16Lease{
		onClose: func() {
			if capturedRefund == nil {
				t.Fatal("missing captured refund")
			}
			sawUsedDuringClose = capturedRefund.used
			sawPooledDuringClose = capturedRefund.poolKind == ownedMapPoolSingleEntry
		},
	}

	m, err := base.SetSingle("k", val, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		lease.charge = bytes
		return lease, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	capturedRefund = &m.allocation.refund
	if capturedRefund.poolKind != ownedMapPoolSingleEntry {
		t.Fatalf("expected poolKind=%d on len==1 slab, got %d", ownedMapPoolSingleEntry, capturedRefund.poolKind)
	}

	if !m.Release() {
		t.Fatal("expected last release")
	}
	comp, err := m.Finish()
	if err != nil {
		t.Fatal(err)
	}
	// Before Complete(): lease is not closed and refund is still marked used/pooled.
	if lease.closed.Load() != 0 {
		t.Fatalf("lease closed before Complete(): %d", lease.closed.Load())
	}
	if !capturedRefund.used || capturedRefund.poolKind != ownedMapPoolSingleEntry {
		t.Fatalf("slab scrubbed before Complete(): used=%v poolKind=%d", capturedRefund.used, capturedRefund.poolKind)
	}
	comp.Complete()
	if lease.closed.Load() != 1 {
		t.Fatalf("lease closed = %d, want 1", lease.closed.Load())
	}
	if !sawUsedDuringClose || !sawPooledDuringClose {
		t.Fatalf("slab was recycled before lease.Close() finished: used=%v pooled=%v", sawUsedDuringClose, sawPooledDuringClose)
	}
	// Single-threaded test: no concurrent SetSingle can pop the slab yet.
	if capturedRefund.used || capturedRefund.poolKind != ownedMapPoolNone || capturedRefund.lease != nil || capturedRefund.next != nil {
		t.Fatalf("refund not scrubbed after Complete(): %+v", capturedRefund)
	}
}

func TestW16_OwnedMapSingleEntrySlab_ReleaseFailureDoesNotRecycle(t *testing.T) {
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Set("k", &ownedTestValue{}); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if base.Release() {
			c, _ := base.Finish()
			c.Complete()
		}
	}()

	sentinel := errors.New("release failed")
	vFail := &ownedTestValue{fail: sentinel}
	lease := &w16Lease{}
	m, err := base.SetSingle("k", vFail, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		lease.charge = bytes
		return lease, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !m.Release() {
		t.Fatal("expected last release")
	}
	comp, err := m.Finish()
	if !errors.Is(err, sentinel) {
		t.Fatalf("Finish err = %v, want %v", err, sentinel)
	}
	comp.Complete()
	if lease.closed.Load() != 0 {
		t.Fatalf("lease closed on failed release: %d", lease.closed.Load())
	}
	if comp.recycleRefund != nil {
		t.Fatal("failed slab must not be scheduled for recycling")
	}
	// Repeated Finish returns cached error without recycling.
	comp2, err2 := m.Finish()
	if !errors.Is(err2, sentinel) || comp2.recycleRefund != nil {
		t.Fatalf("second Finish: err=%v recycle=%v", err2, comp2.recycleRefund)
	}
}

func TestW16_OwnedMapSingleEntrySlab_ConcurrentRefcountRecycling(t *testing.T) {
	// Exercise two distinct (K, V) instantiations concurrently under -race,
	// including shared root edges where a successor outlives the slab owner.
	runString := func() {
		b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Set("k", &ownedTestValue{}); err != nil {
			t.Fatal(err)
		}
		base := b.Seal()
		defer func() {
			if base.Release() {
				c, _ := base.Finish()
				c.Complete()
			}
		}()

		const workers = 8
		const iters = 128
		var totalLeases, closedLeases atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func() {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					val := &ownedTestValue{}
					l := &w16Lease{}
					totalLeases.Add(1)
					m, err := base.SetSingle("k", val, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
						l.charge = bytes
						return l, nil
					})
					if err != nil {
						t.Errorf("SetSingle: %v", err)
						return
					}
					// Share m's root with a no-op builder successor so m.Finish()
					// drops refs 2->1 and successor.Finish() drops 1->0.
					sb, err := NewOwnedMapBuilder(m, 0, ownedTestLifetime{}, perfNoopAdmit)
					if err != nil {
						t.Errorf("NewOwnedMapBuilder: %v", err)
						return
					}
					shared := sb.Seal()
					if m.Release() {
						c, err := m.Finish()
						if err != nil {
							t.Errorf("m.Finish: %v", err)
							return
						}
						c.Complete()
					}
					if l.closed.Load() != 0 {
						t.Errorf("lease closed while shared successor alive")
						return
					}
					if got, ok := shared.Get("k"); !ok || got != val {
						t.Errorf("shared.Get(k) = (%v, %v), want (%v, true)", got, ok, val)
						return
					}
					if shared.Release() {
						c, err := shared.Finish()
						if err != nil {
							t.Errorf("shared.Finish: %v", err)
							return
						}
						c.Complete()
					}
					closedLeases.Add(l.closed.Load())
					if val.refs != 0 || val.destroys != 1 {
						t.Errorf("val lifecycle: refs=%d destroys=%d", val.refs, val.destroys)
						return
					}
				}
			}()
		}
		wg.Wait()
		if closedLeases.Load() != totalLeases.Load() {
			t.Fatalf("string closedLeases=%d total=%d", closedLeases.Load(), totalLeases.Load())
		}
	}

	runUint64 := func() {
		b, err := NewOwnedMapBuilder[uint64, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Set(42, &ownedTestValue{}); err != nil {
			t.Fatal(err)
		}
		base := b.Seal()
		defer func() {
			if base.Release() {
				c, _ := base.Finish()
				c.Complete()
			}
		}()

		const workers = 4
		const iters = 128
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					val := &ownedTestValue{}
					l := &w16Lease{}
					m, err := base.SetSingle(42, val, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
						l.charge = bytes
						return l, nil
					})
					if err != nil {
						t.Errorf("SetSingle uint64: %v", err)
						return
					}
					got, ok := m.Get(42)
					if !ok || got != val {
						t.Errorf("uint64 Get(42) = (%v, %v), want (%v, true)", got, ok, val)
						return
					}
					if m.Release() {
						c, err := m.Finish()
						if err != nil {
							t.Errorf("Finish uint64: %v", err)
							return
						}
						c.Complete()
					}
					if l.closed.Load() != 1 || val.refs != 0 || val.destroys != 1 {
						t.Errorf("uint64 lifecycle: closed=%d refs=%d destroys=%d", l.closed.Load(), val.refs, val.destroys)
						return
					}
				}
			}(w)
		}
		wg.Wait()
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); runString() }()
	go func() { defer wg.Done(); runUint64() }()
	wg.Wait()
}

func TestW16_MapGrowthCapacityPostSplit(t *testing.T) {
	// Degree 32 (max=63): split leaves len=cap=31; growth must jump directly to 63
	// instead of 62 -> 63.
	if got := mapGrowthCapacity(31, 31, 1, 63); got != 63 {
		t.Fatalf("mapGrowthCapacity(31, 31, 1, 63) = %d, want 63", got)
	}
	// Small trees (max <= 4) stay unchanged.
	if got := mapGrowthCapacity(1, 1, 1, 3); got != 2 {
		t.Fatalf("mapGrowthCapacity(1, 1, 1, 3) = %d, want 2", got)
	}
	// Verify post-split leaf fill executes with 1 growth allocation (cap 31 -> 63),
	// not 2 (31 -> 62 -> 63).
	m := NewMap[int, int](32)
	for i := 0; i < 64; i++ {
		m.Set(i*2, i)
	}
	if m.root.leaf() || len(*m.root.children) != 2 {
		t.Fatalf("expected 1 split into 2 leaves")
	}
	left := (*m.root.children)[0]
	if len(left.items) != 31 || cap(left.items) != 31 {
		t.Fatalf("expected post-split left len=cap=31, got len=%d cap=%d", len(left.items), cap(left.items))
	}
	beforeCharge := m.AllocationCharge()
	m.Set(1, 999)
	if cap(left.items) != 63 {
		t.Fatalf("expected left cap=63 after first post-split insert, got %d", cap(left.items))
	}
	afterFirst := m.AllocationCharge()
	// Filling remaining 30 slots up to len=63 must cause zero additional allocations.
	for i := 0; i < 31; i++ {
		m.Set(i*2+1, i)
	}
	// i=0 already inserted key 1; remaining i=1..30 insert 30 new keys, bringing
	// left to 62 entries with no split and zero additional allocations.
	if m.AllocationCharge() != afterFirst {
		t.Fatalf("unexpected charge growth before split: before=%d afterFirst=%d now=%d len=%d", beforeCharge, afterFirst, m.AllocationCharge(), len(left.items))
	}
	checkMutationCounts(t, m)
}

type w16NestedMapLifetime struct{}

func (w16NestedMapLifetime) Retain(m *OwnedMap[string, *ownedTestValue]) { m.Retain() }
func (w16NestedMapLifetime) Release(m *OwnedMap[string, *ownedTestValue]) (OwnedMapCompletion, error) {
	if !m.Release() {
		return OwnedMapCompletion{}, nil
	}
	return m.Finish()
}

func TestW16_OwnedMapSingleEntrySlab_MultiAppendAndNestedFinish(t *testing.T) {
	// 1. Multi-Append of 6 same-pool single-entry slabs (1 primary + 3 inline + 2 overflow).
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Set("k", &ownedTestValue{}); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if base.Release() {
			c, _ := base.Finish()
			c.Complete()
		}
	}()

	const nSlabs = 6
	var combined OwnedMapCompletion
	refunds := make([]*OwnedMapRefund, nSlabs)
	leases := make([]*w16Lease, nSlabs)
	vals := make([]*ownedTestValue, nSlabs)
	sawUsed := make([]bool, nSlabs)
	for i := 0; i < nSlabs; i++ {
		idx := i
		vals[i] = &ownedTestValue{}
		leases[i] = &w16Lease{
			onClose: func() {
				sawUsed[idx] = refunds[idx].used
			},
		}
		m, err := base.SetSingle("k", vals[i], ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
			leases[idx].charge = bytes
			return leases[idx], nil
		})
		if err != nil {
			t.Fatal(err)
		}
		refunds[i] = &m.allocation.refund
		if !m.Release() {
			t.Fatalf("slab %d expected last release", i)
		}
		c, err := m.Finish()
		if err != nil {
			t.Fatal(err)
		}
		combined.Append(c)
	}
	if combined.recycleRefund == nil || int(combined.recycleCount) != len(combined.recycleExtra) || len(combined.recycleMore) != nSlabs-1-len(combined.recycleExtra) {
		t.Fatalf("unexpected recycle layout: primary=%v count=%d more=%d", combined.recycleRefund != nil, combined.recycleCount, len(combined.recycleMore))
	}
	combined.Complete()
	for i := 0; i < nSlabs; i++ {
		if leases[i].closed.Load() != 1 || !sawUsed[i] {
			t.Fatalf("slab %d lease/order mismatch: closed=%d sawUsed=%v", i, leases[i].closed.Load(), sawUsed[i])
		}
		if vals[i].refs != 0 || vals[i].destroys != 1 {
			t.Fatalf("slab %d val lifecycle: refs=%d destroys=%d", i, vals[i].refs, vals[i].destroys)
		}
		if refunds[i].used || refunds[i].poolKind != ownedMapPoolNone || refunds[i].lease != nil || refunds[i].next != nil {
			t.Fatalf("slab %d refund not scrubbed after Complete(): %+v", i, refunds[i])
		}
	}

	// Verify 4-slab multi-Append stays 0 allocs/op on non-race steady state.
	if !w16RaceEnabled() {
		v := &ownedTestValue{}
		allocs := testing.AllocsPerRun(100, func() {
			var batch OwnedMapCompletion
			for i := 0; i < 4; i++ {
				m, err := base.SetSingle("k", v, ownedTestLifetime{}, perfNoopAdmit)
				if err != nil {
					t.Fatal(err)
				}
				if !m.Release() {
					t.Fatal("expected last release")
				}
				c, err := m.Finish()
				if err != nil {
					t.Fatal(err)
				}
				batch.Append(c)
			}
			batch.Complete()
		})
		if allocs != 0 {
			t.Fatalf("4-slab multi-Append steady-state allocs/op = %.2f, want 0", allocs)
		}
	}

	// 2. Nested single-entry OwnedMap inside single-entry OwnedMap.
	innerBase := func() *OwnedMap[string, *ownedTestValue] {
		ib, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		if err := ib.Set("ik", &ownedTestValue{}); err != nil {
			t.Fatal(err)
		}
		return ib.Seal()
	}()
	defer func() {
		if innerBase.Release() {
			c, _ := innerBase.Finish()
			c.Complete()
		}
	}()
	innerVal := &ownedTestValue{}
	var innerRefund *OwnedMapRefund
	var innerSawUsed bool
	innerLease := &w16Lease{onClose: func() { innerSawUsed = innerRefund.used }}
	inner, err := innerBase.SetSingle("ik", innerVal, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		innerLease.charge = bytes
		return innerLease, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	innerRefund = &inner.allocation.refund

	outerBuilder, err := NewOwnedMapBuilder[string, *OwnedMap[string, *ownedTestValue]](nil, 1, w16NestedMapLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	outerSeed := func() *OwnedMap[string, *ownedTestValue] {
		ib, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		if err := ib.Set("seed", &ownedTestValue{}); err != nil {
			t.Fatal(err)
		}
		return ib.Seal()
	}()
	if err := outerBuilder.Set("ok", outerSeed); err != nil {
		t.Fatal(err)
	}
	outerBase := outerBuilder.Seal()
	if outerSeed.Release() {
		c, _ := outerSeed.Finish()
		c.Complete()
	}
	defer func() {
		if outerBase.Release() {
			c, _ := outerBase.Finish()
			c.Complete()
		}
	}()

	var outerRefund *OwnedMapRefund
	var outerSawUsed bool
	outerLease := &w16Lease{onClose: func() { outerSawUsed = outerRefund.used }}
	outer, err := outerBase.SetSingle("ok", inner, w16NestedMapLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		outerLease.charge = bytes
		return outerLease, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	outerRefund = &outer.allocation.refund
	// Drop creator's reference so outer holds the sole remaining ref on inner.
	if inner.Release() {
		t.Fatal("inner released while retained by outer")
	}
	if !outer.Release() {
		t.Fatal("expected last release on outer")
	}
	comp, err := outer.Finish()
	if err != nil {
		t.Fatal(err)
	}
	if comp.recycleRefund == nil || comp.recycleCount != 1 {
		t.Fatalf("expected both inner and outer single-entry slabs queued for recycling, got primary=%v count=%d", comp.recycleRefund != nil, comp.recycleCount)
	}
	comp.Complete()
	if outerLease.closed.Load() != 1 || innerLease.closed.Load() != 1 || !outerSawUsed || !innerSawUsed {
		t.Fatalf("nested lease/order mismatch: outer=(%d,%v) inner=(%d,%v)", outerLease.closed.Load(), outerSawUsed, innerLease.closed.Load(), innerSawUsed)
	}
	if outerRefund.used || outerRefund.poolKind != ownedMapPoolNone || innerRefund.used || innerRefund.poolKind != ownedMapPoolNone {
		t.Fatalf("nested refunds not scrubbed after Complete(): outer=%+v inner=%+v", outerRefund, innerRefund)
	}
	if innerVal.refs != 0 || innerVal.destroys != 1 {
		t.Fatalf("inner val lifecycle: refs=%d destroys=%d", innerVal.refs, innerVal.destroys)
	}
}

func BenchmarkW16_OwnedMapSetSingle_Len1(b *testing.B) {
	builder, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		b.Fatal(err)
	}
	if err := builder.Set("primary", &ownedTestValue{}); err != nil {
		b.Fatal(err)
	}
	base := builder.Seal()
	defer func() {
		if base.Release() {
			c, _ := base.Finish()
			c.Complete()
		}
	}()
	val := &ownedTestValue{}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		next, err := base.SetSingle("primary", val, ownedTestLifetime{}, perfNoopAdmit)
		if err != nil {
			b.Fatal(err)
		}
		if next.Release() {
			c, err := next.Finish()
			if err != nil {
				b.Fatal(err)
			}
			c.Complete()
		}
	}
}

func BenchmarkW16_MapPostSplitLeafFill(b *testing.B) {
	base := NewMap[int, int](32)
	for i := 0; i < 64; i++ {
		base.Set(i*2, i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f := base.Copy()
		for k := 0; k < 32; k++ {
			f.Set(k*2+1, k)
		}
		compositeAllocationSink = f
	}
	compositeAllocationSink = nil
}
