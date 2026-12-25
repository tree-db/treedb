package cowbtree

import (
	"errors"
	"testing"
	"unsafe"
)

func TestW8_OwnedMapSetSingleEntrySlab_SizeChargeAndAllocs(t *testing.T) {
	entrySize := unsafe.Sizeof(ownedMapSingleEntrySlab[string, *ownedTestValue]{})
	leafSize := unsafe.Sizeof(ownedMapSingleLeafSlab[string, *ownedTestValue]{})
	if entrySize >= leafSize {
		t.Fatalf("expected ownedMapSingleEntrySlab (%d B) < ownedMapSingleLeafSlab (%d B)", entrySize, leafSize)
	}
	entryCharge := ownedMapSingleEntryCharge[string, *ownedTestValue]()
	leafCharge, err := ownedMapSingleLeafCharge[string, *ownedTestValue](1)
	if err != nil {
		t.Fatalf("ownedMapSingleLeafCharge(1): %v", err)
	}
	if entryCharge >= leafCharge {
		t.Fatalf("expected ownedMapSingleEntryCharge (%d) < ownedMapSingleLeafCharge(1) (%d)", entryCharge, leafCharge)
	}
	builderCharge, err := ownedMapBuilderCharge[string, *ownedTestValue](1, 63, 1)
	if err != nil {
		t.Fatalf("ownedMapBuilderCharge(1): %v", err)
	}
	if entryCharge >= builderCharge {
		t.Fatalf("expected ownedMapSingleEntryCharge (%d) < builderCharge (%d)", entryCharge, builderCharge)
	}

	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	v0 := &ownedTestValue{}
	if err := b.Set("primary", v0); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if base.Release() {
			comp, err := base.Finish()
			if err != nil {
				t.Fatalf("base.Finish: %v", err)
			}
			comp.Complete()
		}
	}()

	v1 := &ownedTestValue{}
	lease := &ownedTestLease{}
	next, err := base.SetSingle("primary", v1, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		lease.charge = bytes
		return lease, nil
	})
	if err != nil {
		t.Fatalf("SetSingle(len=1): %v", err)
	}
	if lease.charge != entryCharge {
		t.Fatalf("SetSingle(len=1) charge = %d, want %d", lease.charge, entryCharge)
	}
	if next.Len() != 1 {
		t.Fatalf("next.Len() = %d, want 1", next.Len())
	}
	got, ok := next.Get("primary")
	if !ok || got != v1 {
		t.Fatalf("next.Get(primary) = (%v, %v), want (%v, true)", got, ok, v1)
	}
	if v1.refs != 1 {
		t.Fatalf("v1.refs = %d, want 1", v1.refs)
	}
	if !next.Release() {
		t.Fatal("next.Release() = false, want true")
	}
	comp, err := next.Finish()
	if err != nil {
		t.Fatalf("next.Finish: %v", err)
	}
	comp.Complete()
	if lease.closed != 1 {
		t.Fatalf("lease closed = %d, want 1", lease.closed)
	}
	if v1.refs != 0 || v1.destroys != 1 {
		t.Fatalf("v1 lifecycle mismatch: refs=%d destroys=%d", v1.refs, v1.destroys)
	}

	// Verify 1 alloc/op on steady-state len==1 SetSingle replace.
	vBench := &ownedTestValue{}
	allocs := testing.AllocsPerRun(100, func() {
		m, err := base.SetSingle("primary", vBench, ownedTestLifetime{}, perfNoopAdmit)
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
	if allocs > 1 {
		t.Fatalf("SetSingle(len=1) allocs/op = %.1f, want <= 1", allocs)
	}
}

func TestW8_OwnedMapSetSingleEntrySlab_GrowthAndFailedAdmit(t *testing.T) {
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	v0 := &ownedTestValue{}
	if err := b.Set("primary", v0); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if base.Release() {
			c, _ := base.Finish()
			c.Complete()
		}
	}()

	// Failed admit must not retain value or leak.
	vFail := &ownedTestValue{}
	sentinel := errors.New("admit refused")
	if _, err := base.SetSingle("primary", vFail, ownedTestLifetime{}, func(uint64) (OwnedMapLease, error) {
		return nil, sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("failed admit err = %v, want %v", err, sentinel)
	}
	if vFail.refs != 0 {
		t.Fatalf("vFail.refs = %d after failed admit, want 0", vFail.refs)
	}

	// Replace len=1 -> len=1 (singleEntrySlab), then grow len=1 -> len=2 (singleLeafSlab).
	v1 := &ownedTestValue{}
	m1, err := base.SetSingle("primary", v1, ownedTestLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if m1.Release() {
			c, err := m1.Finish()
			if err != nil {
				t.Fatal(err)
			}
			c.Complete()
		}
	}()

	v2 := &ownedTestValue{}
	var growCharge uint64
	wantGrowCharge, err := ownedMapSingleLeafCharge[string, *ownedTestValue](2)
	if err != nil {
		t.Fatal(err)
	}
	m2, err := m1.SetSingle("secondary", v2, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		growCharge = bytes
		return perfNoopLease{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if m2.Release() {
			c, err := m2.Finish()
			if err != nil {
				t.Fatal(err)
			}
			c.Complete()
		}
	}()
	if growCharge != wantGrowCharge {
		t.Fatalf("grow len=1->2 charge = %d, want %d", growCharge, wantGrowCharge)
	}
	if m2.Len() != 2 {
		t.Fatalf("m2.Len() = %d, want 2", m2.Len())
	}
	if g1, ok := m2.Get("primary"); !ok || g1 != v1 {
		t.Fatalf("m2.Get(primary) = (%v, %v), want (%v, true)", g1, ok, v1)
	}
	if g2, ok := m2.Get("secondary"); !ok || g2 != v2 {
		t.Fatalf("m2.Get(secondary) = (%v, %v), want (%v, true)", g2, ok, v2)
	}

	// Verify SetSmallBatch with duplicate keys on len=1 still charges ownedMapSingleLeafCharge(1).
	var batchCharge uint64
	wantBatchCharge, err := ownedMapSingleLeafCharge[string, *ownedTestValue](1)
	if err != nil {
		t.Fatal(err)
	}
	v3 := &ownedTestValue{}
	mBatch, err := m1.SetSmallBatch([]string{"primary", "primary"}, []*ownedTestValue{v2, v3}, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		batchCharge = bytes
		return perfNoopLease{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if batchCharge != wantBatchCharge {
		t.Fatalf("SetSmallBatch duplicate-key len=1 charge = %d, want %d", batchCharge, wantBatchCharge)
	}
	if mBatch.Release() {
		c, err := mBatch.Finish()
		if err != nil {
			t.Fatal(err)
		}
		c.Complete()
	}
}

func BenchmarkW8_OwnedMapSetSingle_Len1(b *testing.B) {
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
