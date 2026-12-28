package cowbtree

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

type w23AtomicValue struct {
	refs     atomic.Int64
	destroys atomic.Int64
	fail     error
}

type w23AtomicLifetime struct{}

func (w23AtomicLifetime) Retain(v *w23AtomicValue) {
	if v != nil {
		v.refs.Add(1)
	}
}

func (w23AtomicLifetime) Release(v *w23AtomicValue) (OwnedMapCompletion, error) {
	if v == nil {
		return OwnedMapCompletion{}, nil
	}
	n := v.refs.Add(-1)
	if n < 0 {
		panic("w23: atomic value double release")
	}
	if n == 0 {
		v.destroys.Add(1)
		return OwnedMapCompletion{}, v.fail
	}
	return OwnedMapCompletion{}, nil
}

func w23BuildStringMap(t *testing.T, count int) (*OwnedMap[string, *ownedTestValue], []string) {
	t.Helper()
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, count, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, count)
	for i := 0; i < count; i++ {
		keys[i] = fmt.Sprintf("k%02d", i)
		if err := b.Set(keys[i], &ownedTestValue{}); err != nil {
			t.Fatal(err)
		}
	}
	return b.Seal(), keys
}

func w23FinishOwnedMap[K ordered, V any](t *testing.T, m *OwnedMap[K, V]) {
	t.Helper()
	if m == nil {
		return
	}
	if m.Release() {
		c, err := m.Finish()
		if err != nil {
			t.Fatalf("Finish: %v", err)
		}
		c.Complete()
	}
}

func TestW23_OwnedMapRefund_SizeParityAndSteadyStateAllocs(t *testing.T) {
	wantRefundSize := uintptr(32)
	if unsafe.Sizeof(uintptr(0)) == 4 {
		wantRefundSize = 16
	}
	if got := unsafe.Sizeof(OwnedMapRefund{}); got != wantRefundSize {
		t.Fatalf("sizeof(OwnedMapRefund) = %d, want %d", got, wantRefundSize)
	}

	for _, count := range []int{2, 3, 4} {
		t.Run(fmt.Sprintf("SetSingle_Len%d", count), func(t *testing.T) {
			base, keys := w23BuildStringMap(t, count)
			defer w23FinishOwnedMap(t, base)

			val := &ownedTestValue{}
			warm, err := base.SetSingle(keys[0], val, ownedTestLifetime{}, perfNoopAdmit)
			if err != nil {
				t.Fatal(err)
			}
			w23FinishOwnedMap(t, warm)

			allocs := testing.AllocsPerRun(200, func() {
				m, err := base.SetSingle(keys[0], val, ownedTestLifetime{}, perfNoopAdmit)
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
				if allocs > 1 {
					t.Fatalf("race steady-state SetSingle(len=%d) allocs/op = %.2f, want <= 1", count, allocs)
				}
			} else if allocs != 0 {
				t.Fatalf("steady-state SetSingle(len=%d) allocs/op = %.2f, want 0", count, allocs)
			}
		})

		t.Run(fmt.Sprintf("SetSmallBatch_Len%d", count), func(t *testing.T) {
			base, keys := w23BuildStringMap(t, count)
			defer w23FinishOwnedMap(t, base)

			updKeys := []string{keys[count-1], keys[0]}
			updVals := []*ownedTestValue{&ownedTestValue{}, &ownedTestValue{}}
			warm, err := base.SetSmallBatch(updKeys, updVals, ownedTestLifetime{}, perfNoopAdmit)
			if err != nil {
				t.Fatal(err)
			}
			w23FinishOwnedMap(t, warm)

			allocs := testing.AllocsPerRun(200, func() {
				m, err := base.SetSmallBatch(updKeys, updVals, ownedTestLifetime{}, perfNoopAdmit)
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
				if allocs > 1 {
					t.Fatalf("race steady-state SetSmallBatch(len=%d) allocs/op = %.2f, want <= 1", count, allocs)
				}
			} else if allocs != 0 {
				t.Fatalf("steady-state SetSmallBatch(len=%d) allocs/op = %.2f, want 0", count, allocs)
			}
		})
	}
}

func TestW23_OwnedMapSingleLeafSlab_RecycledStrictlyAfterLeaseClose(t *testing.T) {
	refundOff := unsafe.Offsetof(ownedMapSingleLeafSlab[string, *ownedTestValue]{}.alloc) + unsafe.Offsetof(ownedMapAllocation{}.refund)

	cases := []struct {
		name      string
		baseCount int
		useBatch  bool
	}{
		{name: "SetSingle_Inline2", baseCount: 2, useBatch: false},
		{name: "SetSingle_Inline4", baseCount: 4, useBatch: false},
		{name: "SetSingle_Heap6", baseCount: 6, useBatch: false},
		{name: "SetSmallBatch_Inline2", baseCount: 2, useBatch: true},
		{name: "SetSmallBatch_Inline4", baseCount: 4, useBatch: true},
		{name: "SetSmallBatch_Heap6", baseCount: 6, useBatch: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base, keys := w23BuildStringMap(t, tc.baseCount)
			defer w23FinishOwnedMap(t, base)

			var capturedRefund *OwnedMapRefund
			var sawUsedDuringClose bool
			var sawKindDuringClose uint8
			lease := &w16Lease{}
			lease.onClose = func() {
				if capturedRefund == nil {
					t.Fatal("missing captured refund")
				}
				sawUsedDuringClose = capturedRefund.used
				sawKindDuringClose = capturedRefund.poolKind
			}
			admit := func(bytes uint64) (OwnedMapLease, error) {
				lease.charge = bytes
				return lease, nil
			}

			var (
				m   *OwnedMap[string, *ownedTestValue]
				err error
			)
			v0 := &ownedTestValue{}
			v1 := &ownedTestValue{}
			if tc.useBatch {
				m, err = base.SetSmallBatch(
					[]string{keys[tc.baseCount-1], keys[0]},
					[]*ownedTestValue{v1, v0},
					ownedTestLifetime{},
					admit,
				)
			} else {
				m, err = base.SetSingle(keys[0], v0, ownedTestLifetime{}, admit)
			}
			if err != nil {
				t.Fatal(err)
			}
			if m.Len() != tc.baseCount {
				t.Fatalf("Len() = %d, want %d", m.Len(), tc.baseCount)
			}
			if got, ok := m.Get(keys[0]); !ok || got != v0 {
				t.Fatalf("Get(%s) = (%v, %v), want (%v, true)", keys[0], got, ok, v0)
			}
			if tc.useBatch {
				if got, ok := m.Get(keys[tc.baseCount-1]); !ok || got != v1 {
					t.Fatalf("Get(%s) = (%v, %v), want (%v, true)", keys[tc.baseCount-1], got, ok, v1)
				}
			}

			capturedRefund = &m.allocation.refund
			if capturedRefund.poolKind != ownedMapPoolSingleLeaf {
				t.Fatalf("poolKind = %d, want %d", capturedRefund.poolKind, ownedMapPoolSingleLeaf)
			}
			slab := (*ownedMapSingleLeafSlab[string, *ownedTestValue])(unsafe.Add(unsafe.Pointer(capturedRefund), -int(refundOff)))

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
			if !capturedRefund.used || capturedRefund.poolKind != ownedMapPoolSingleLeaf {
				t.Fatalf("slab scrubbed before Complete(): used=%v poolKind=%d", capturedRefund.used, capturedRefund.poolKind)
			}

			comp.Complete()

			if lease.closed.Load() != 1 {
				t.Fatalf("lease closed = %d, want 1", lease.closed.Load())
			}
			if !sawUsedDuringClose || sawKindDuringClose != ownedMapPoolSingleLeaf {
				t.Fatalf("slab recycled before lease.Close() finished: used=%v poolKind=%d", sawUsedDuringClose, sawKindDuringClose)
			}
			if capturedRefund.used || capturedRefund.poolKind != ownedMapPoolNone || capturedRefund.lease != nil || capturedRefund.next != nil {
				t.Fatalf("refund not scrubbed after Complete(): %+v", capturedRefund)
			}
			for i := range slab.inline {
				if slab.inline[i].key != "" || slab.inline[i].value != nil {
					t.Fatalf("slab.inline[%d] not scrubbed after Complete(): %+v", i, slab.inline[i])
				}
			}
			if v0.refs != 0 || v0.destroys != 1 {
				t.Fatalf("v0 lifecycle: refs=%d destroys=%d", v0.refs, v0.destroys)
			}
			if tc.useBatch && (v1.refs != 0 || v1.destroys != 1) {
				t.Fatalf("v1 lifecycle: refs=%d destroys=%d", v1.refs, v1.destroys)
			}
		})
	}
}

func TestW23_OwnedMapSingleLeafSlab_PartialReleaseFailureDoesNotRecycle(t *testing.T) {
	cases := []struct {
		name      string
		baseCount int
		useBatch  bool
	}{
		{name: "SetSingle_Inline3", baseCount: 3, useBatch: false},
		{name: "SetSingle_Heap6", baseCount: 6, useBatch: false},
		{name: "SetSmallBatch_Inline3", baseCount: 3, useBatch: true},
		{name: "SetSmallBatch_Heap6", baseCount: 6, useBatch: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base, keys := w23BuildStringMap(t, tc.baseCount)
			defer w23FinishOwnedMap(t, base)

			sentinel := errors.New("w23 release failed")
			vFail := &ownedTestValue{fail: sentinel}
			vOK := &ownedTestValue{}
			lease := &w16Lease{}
			admit := func(bytes uint64) (OwnedMapLease, error) {
				lease.charge = bytes
				return lease, nil
			}

			var (
				m   *OwnedMap[string, *ownedTestValue]
				err error
			)
			if tc.useBatch {
				m, err = base.SetSmallBatch(
					[]string{keys[0], keys[tc.baseCount-1]},
					[]*ownedTestValue{vOK, vFail},
					ownedTestLifetime{},
					admit,
				)
			} else {
				m, err = base.SetSingle(keys[0], vFail, ownedTestLifetime{}, admit)
			}
			if err != nil {
				t.Fatal(err)
			}
			refund := &m.allocation.refund
			if refund.poolKind != ownedMapPoolSingleLeaf {
				t.Fatalf("poolKind = %d, want %d", refund.poolKind, ownedMapPoolSingleLeaf)
			}

			if !m.Release() {
				t.Fatal("expected last release")
			}
			comp, err := m.Finish()
			if !errors.Is(err, sentinel) {
				t.Fatalf("Finish err = %v, want %v", err, sentinel)
			}
			if comp.recycleRefund != nil {
				t.Fatal("failed single-leaf slab must not be scheduled for recycling")
			}
			comp.Complete()

			if lease.closed.Load() != 0 {
				t.Fatalf("lease closed on failed release: %d", lease.closed.Load())
			}
			if refund.used || refund.poolKind != ownedMapPoolSingleLeaf {
				t.Fatalf("unexpected refund state after failed Finish: used=%v poolKind=%d", refund.used, refund.poolKind)
			}
			if tc.useBatch && (vOK.refs != 0 || vOK.destroys != 1) {
				t.Fatalf("sibling vOK not released cleanly: refs=%d destroys=%d", vOK.refs, vOK.destroys)
			}

			// Repeated Finish returns cached error without recycling.
			comp2, err2 := m.Finish()
			if !errors.Is(err2, sentinel) || comp2.recycleRefund != nil {
				t.Fatalf("second Finish: err=%v recycle=%v", err2, comp2.recycleRefund)
			}
			comp2.Complete()
			if lease.closed.Load() != 0 {
				t.Fatalf("lease closed on repeated failed Finish: %d", lease.closed.Load())
			}
		})
	}
}

func TestW23_OwnedMapSingleLeafSlab_ConcurrentStress(t *testing.T) {
	runString := func(baseCount int) {
		b, err := NewOwnedMapBuilder[string, *w23AtomicValue](nil, baseCount, w23AtomicLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		keys := make([]string, baseCount)
		for i := 0; i < baseCount; i++ {
			keys[i] = fmt.Sprintf("col_%02d", i)
			if err := b.Set(keys[i], &w23AtomicValue{}); err != nil {
				t.Fatal(err)
			}
		}
		base := b.Seal()
		defer w23FinishOwnedMap(t, base)

		const workers = 6
		const iters = 100
		var totalLeases, closedLeases atomic.Int64
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					l := &w16Lease{}
					totalLeases.Add(1)
					admit := func(bytes uint64) (OwnedMapLease, error) {
						l.charge = bytes
						return l, nil
					}
					var (
						m   *OwnedMap[string, *w23AtomicValue]
						err error
					)
					v0 := &w23AtomicValue{}
					v1 := &w23AtomicValue{}
					if (i+id)%2 == 0 {
						m, err = base.SetSingle(keys[i%baseCount], v0, w23AtomicLifetime{}, admit)
					} else {
						k0 := keys[i%baseCount]
						k1 := keys[(i+1)%baseCount]
						m, err = base.SetSmallBatch([]string{k1, k0}, []*w23AtomicValue{v1, v0}, w23AtomicLifetime{}, admit)
					}
					if err != nil {
						t.Errorf("string mutate failed: %v", err)
						return
					}
					// Exercise Retain/Release and shared root via zero-mutation successor.
					m.Retain()
					sb, err := NewOwnedMapBuilder(m, 0, w23AtomicLifetime{}, perfNoopAdmit)
					if err != nil {
						t.Errorf("NewOwnedMapBuilder: %v", err)
						return
					}
					shared := sb.Seal()
					if m.Release() {
						t.Errorf("m released while extra Retain active")
						return
					}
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
					if got, ok := shared.Get(keys[i%baseCount]); !ok || got != v0 {
						t.Errorf("shared.Get mismatch: got=(%v,%v) want=(%v,true)", got, ok, v0)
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
					if v0.refs.Load() != 0 || v0.destroys.Load() != 1 {
						t.Errorf("v0 lifecycle: refs=%d destroys=%d", v0.refs.Load(), v0.destroys.Load())
						return
					}
				}
			}(w)
		}
		wg.Wait()
		if closedLeases.Load() != totalLeases.Load() {
			t.Fatalf("string(len=%d) closedLeases=%d total=%d", baseCount, closedLeases.Load(), totalLeases.Load())
		}
	}

	runUint64 := func(baseCount int) {
		b, err := NewOwnedMapBuilder[uint64, *w23AtomicValue](nil, baseCount, w23AtomicLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < baseCount; i++ {
			if err := b.Set(uint64(i+1), &w23AtomicValue{}); err != nil {
				t.Fatal(err)
			}
		}
		base := b.Seal()
		defer w23FinishOwnedMap(t, base)

		const workers = 6
		const iters = 100
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					l := &w16Lease{}
					admit := func(bytes uint64) (OwnedMapLease, error) {
						l.charge = bytes
						return l, nil
					}
					v0 := &w23AtomicValue{}
					v1 := &w23AtomicValue{}
					k0 := uint64((i % baseCount) + 1)
					k1 := uint64(((i + 1) % baseCount) + 1)
					var (
						m   *OwnedMap[uint64, *w23AtomicValue]
						err error
					)
					if (i+id)%2 == 0 {
						m, err = base.SetSingle(k0, v0, w23AtomicLifetime{}, admit)
					} else {
						m, err = base.SetSmallBatch([]uint64{k1, k0}, []*w23AtomicValue{v1, v0}, w23AtomicLifetime{}, admit)
					}
					if err != nil {
						t.Errorf("uint64 mutate failed: %v", err)
						return
					}
					if got, ok := m.Get(k0); !ok || got != v0 {
						t.Errorf("uint64 Get(%d) = (%v,%v), want (%v,true)", k0, got, ok, v0)
						return
					}
					if m.Release() {
						c, err := m.Finish()
						if err != nil {
							t.Errorf("uint64 Finish: %v", err)
							return
						}
						c.Complete()
					}
					if l.closed.Load() != 1 || v0.refs.Load() != 0 || v0.destroys.Load() != 1 {
						t.Errorf("uint64 lifecycle: closed=%d refs=%d destroys=%d", l.closed.Load(), v0.refs.Load(), v0.destroys.Load())
						return
					}
				}
			}(w)
		}
		wg.Wait()
	}

	var wg sync.WaitGroup
	for _, count := range []int{2, 4, 6} {
		c := count
		wg.Add(2)
		go func() { defer wg.Done(); runString(c) }()
		go func() { defer wg.Done(); runUint64(c) }()
	}
	wg.Wait()
}

func BenchmarkW23_OwnedMapSingleLeafSlab(b *testing.B) {
	for _, count := range []int{2, 4, 6} {
		keys := make([]string, count)
		vals := make([]perfOwnedValue, count)
		sb, err := NewOwnedMapBuilder[string, *perfOwnedValue](nil, count, perfOwnedLifetime{}, perfNoopAdmit)
		if err != nil {
			b.Fatal(err)
		}
		for i := 0; i < count; i++ {
			keys[i] = fmt.Sprintf("col_%02d", i)
			if err := sb.Set(keys[i], &vals[i]); err != nil {
				b.Fatal(err)
			}
		}
		base := sb.Seal()
		b.Cleanup(func() {
			if base.Release() {
				c, _ := base.Finish()
				c.Complete()
			}
		})

		var repA, repB perfOwnedValue
		updKeys := []string{keys[count-1], keys[0]}
		updVals := []*perfOwnedValue{&repA, &repB}

		b.Run(fmt.Sprintf("SetSingle/Len%d", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := base.SetSingle(keys[0], &repA, perfOwnedLifetime{}, perfNoopAdmit)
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
		})

		b.Run(fmt.Sprintf("SetSmallBatch/Len%d", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := base.SetSmallBatch(updKeys, updVals, perfOwnedLifetime{}, perfNoopAdmit)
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
		})
	}
}
