package cowbtree

import (
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
)

type w7_1381_countingLifetime struct {
	retains  atomic.Int64
	releases atomic.Int64
}

func (l *w7_1381_countingLifetime) Retain(v *ownedTestValue) {
	l.retains.Add(1)
	if v != nil {
		v.refs++
	}
}

func (l *w7_1381_countingLifetime) Release(v *ownedTestValue) (OwnedMapCompletion, error) {
	l.releases.Add(1)
	if v == nil {
		return OwnedMapCompletion{}, nil
	}
	v.refs--
	if v.refs < 0 {
		panic("w7_1381: value edge double release")
	}
	if v.refs == 0 {
		v.destroys++
		return OwnedMapCompletion{}, v.fail
	}
	return OwnedMapCompletion{}, nil
}

func w7_1381_setSingleSequential[K ordered, V any](
	base *OwnedMap[K, V],
	keys []K,
	values []V,
	lifetime OwnedValueLifetime[V],
	admit OwnedMapAdmit,
) (*OwnedMap[K, V], error) {
	if len(keys) == 0 {
		if base != nil {
			base.Retain()
		}
		return base, nil
	}
	cur := base
	for i := range keys {
		next, err := cur.SetSingle(keys[i], values[i], lifetime, admit)
		if cur != base && cur != nil {
			if cur.Release() {
				done, ferr := cur.Finish()
				done.Complete()
				if err == nil && ferr != nil {
					err = ferr
				}
			}
		}
		if err != nil {
			if next != nil && next.Release() {
				done, _ := next.Finish()
				done.Complete()
			}
			return nil, err
		}
		cur = next
	}
	return cur, nil
}

func w7_1381_buildIntBase(t *testing.T, baseKeys []int) (*OwnedMap[int, *ownedTestValue], []*ownedTestValue, *ownedTestLease) {
	t.Helper()
	if baseKeys == nil {
		return nil, nil, nil
	}
	b, lease := ownedTestBuilder(t, nil, len(baseKeys))
	vals := make([]*ownedTestValue, len(baseKeys))
	for i, k := range baseKeys {
		vals[i] = new(ownedTestValue)
		if err := b.Set(k, vals[i]); err != nil {
			t.Fatal(err)
		}
	}
	return b.Seal(), vals, lease
}

func TestW7_1381_OwnedMapSetSmallBatch_ParityWithSequentialSetSingle(t *testing.T) {
	fullLeafKeys := make([]int, 63)
	for i := range fullLeafKeys {
		fullLeafKeys[i] = i * 2
	}
	nearFullKeys := make([]int, 61)
	for i := range nearFullKeys {
		nearFullKeys[i] = i * 2
	}
	multiLevelKeys := make([]int, 256)
	for i := range multiLevelKeys {
		multiLevelKeys[i] = i * 2
	}

	type scenario struct {
		name           string
		baseKeys       []int
		batchKeys      []int
		expectFastPath bool
		expectHeight   int
	}

	scenarios := []scenario{
		{name: "NilBase_2Keys", baseKeys: nil, batchKeys: []int{20, 10}, expectFastPath: false, expectHeight: 1},
		{name: "EmptyBase_2Keys", baseKeys: []int{}, batchKeys: []int{20, 10}, expectFastPath: false, expectHeight: 1},
		{name: "ZeroKeys_NonNilBase", baseKeys: []int{10, 20}, batchKeys: nil, expectFastPath: false, expectHeight: 1},
		{name: "SingleKey_DelegatesToSetSingle", baseKeys: []int{10, 20}, batchKeys: []int{20}, expectFastPath: true, expectHeight: 1},
		{name: "AllUpdates_2Keys_Inline", baseKeys: []int{10, 20}, batchKeys: []int{10, 20}, expectFastPath: true, expectHeight: 1},
		{name: "AllUpdates_2Keys_Unsorted", baseKeys: []int{10, 20, 30, 40}, batchKeys: []int{30, 10}, expectFastPath: true, expectHeight: 1},
		{name: "AllInserts_InlineCap4", baseKeys: []int{10, 30}, batchKeys: []int{40, 5}, expectFastPath: true, expectHeight: 1},
		{name: "AllInserts_AboveInlineCap", baseKeys: []int{10, 20, 30, 40}, batchKeys: []int{50, 5, 25}, expectFastPath: true, expectHeight: 1},
		{name: "MixedUpdateAndInsert_Unsorted", baseKeys: []int{10, 20, 30}, batchKeys: []int{25, 10, 5, 30, 35}, expectFastPath: true, expectHeight: 1},
		{name: "DuplicateKeys_LastWriteWins_Updates", baseKeys: []int{10, 20, 30}, batchKeys: []int{20, 10, 20, 10}, expectFastPath: true, expectHeight: 1},
		{name: "DuplicateKeys_LastWriteWins_Inserts", baseKeys: []int{10, 30}, batchKeys: []int{20, 5, 20, 25, 5}, expectFastPath: true, expectHeight: 1},
		{name: "DuplicateKeys_CollapseToOne", baseKeys: []int{10, 20}, batchKeys: []int{10, 10, 10}, expectFastPath: true, expectHeight: 1},
		{name: "EightKeys_MaxFastPath", baseKeys: []int{10, 20, 30, 40, 50, 60, 70, 80}, batchKeys: []int{80, 15, 40, 5, 60, 25, 20, 85}, expectFastPath: true, expectHeight: 1},
		{name: "NineKeys_FallbackToSequential", baseKeys: []int{10, 20, 30}, batchKeys: []int{1, 2, 3, 4, 5, 6, 7, 8, 9}, expectFastPath: false, expectHeight: 1},
		{name: "ExactLeafMax63_FastPath", baseKeys: nearFullKeys, batchKeys: []int{121, 1}, expectFastPath: true, expectHeight: 1},
		{name: "ExceedLeafMax_SplitFallback", baseKeys: fullLeafKeys, batchKeys: []int{61, 63}, expectFastPath: false, expectHeight: 2},
		{name: "FullLeafUpdatesOnly_FastPath", baseKeys: fullLeafKeys, batchKeys: []int{100, 10, 60, 20}, expectFastPath: true, expectHeight: 1},
		{name: "MultiLevel_Fallback", baseKeys: multiLevelKeys, batchKeys: []int{200, 101, 20}, expectFastPath: false, expectHeight: 2},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			baseA, valsA, baseLeaseA := w7_1381_buildIntBase(t, sc.baseKeys)
			baseB, valsB, baseLeaseB := w7_1381_buildIntBase(t, sc.baseKeys)

			batchValsA := make([]*ownedTestValue, len(sc.batchKeys))
			batchValsB := make([]*ownedTestValue, len(sc.batchKeys))
			for i := range sc.batchKeys {
				batchValsA[i] = new(ownedTestValue)
				batchValsB[i] = new(ownedTestValue)
			}

			var batchLeases []*ownedTestLease
			batchAdmit := func(bytes uint64) (OwnedMapLease, error) {
				l := &ownedTestLease{charge: bytes}
				batchLeases = append(batchLeases, l)
				return l, nil
			}
			gotBatch, err := baseA.SetSmallBatch(sc.batchKeys, batchValsA, ownedTestLifetime{}, batchAdmit)
			if err != nil {
				t.Fatalf("SetSmallBatch failed: %v", err)
			}

			var seqLeases []*ownedTestLease
			seqAdmit := func(bytes uint64) (OwnedMapLease, error) {
				l := &ownedTestLease{charge: bytes}
				seqLeases = append(seqLeases, l)
				return l, nil
			}
			gotSeq, err := w7_1381_setSingleSequential(baseB, sc.batchKeys, batchValsB, ownedTestLifetime{}, seqAdmit)
			if err != nil {
				t.Fatalf("sequential SetSingle failed: %v", err)
			}

			if len(sc.batchKeys) == 0 {
				if gotBatch != baseA {
					t.Fatal("expected len==0 SetSmallBatch to return retained base")
				}
				if len(batchLeases) != 0 {
					t.Fatalf("expected 0 admits for len==0, got %d", len(batchLeases))
				}
				if gotBatch.Release() {
					t.Fatal("unexpected last release while base still held")
				}
				finishOwnedTest(t, &baseA)
				if gotSeq.Release() {
					t.Fatal("unexpected last release on seq")
				}
				finishOwnedTest(t, &baseB)
				return
			}

			if gotBatch.Len() != gotSeq.Len() {
				t.Fatalf("Len mismatch: SetSmallBatch=%d Seq=%d", gotBatch.Len(), gotSeq.Len())
			}
			if gotBatch.tree.Height() != sc.expectHeight || gotSeq.tree.Height() != sc.expectHeight {
				t.Fatalf("Height mismatch: SetSmallBatch=%d Seq=%d want=%d", gotBatch.tree.Height(), gotSeq.tree.Height(), sc.expectHeight)
			}

			if sc.expectFastPath {
				if len(batchLeases) != 1 {
					t.Fatalf("fast-path admit calls = %d, want 1", len(batchLeases))
				}
				wantCharge, err := ownedMapSingleLeafCharge[int, *ownedTestValue](gotBatch.Len())
				if err != nil {
					t.Fatal(err)
				}
				if batchLeases[0].charge != wantCharge {
					t.Fatalf("fast-path charge = %d, want %d", batchLeases[0].charge, wantCharge)
				}
				assertOwnedMapAllocationIsolation(t, gotBatch)
				if gotBatch.allocation.refs.Load() != 2 {
					t.Fatalf("fast-path alloc refs = %d, want 2", gotBatch.allocation.refs.Load())
				}
				if gotBatch.tree.root.ownership.refs.Load() != 1 {
					t.Fatalf("fast-path root ownership refs = %d, want 1", gotBatch.tree.root.ownership.refs.Load())
				}
			}

			keysA, outValsA := collectOwnedMapEntries(gotBatch)
			keysB, outValsB := collectOwnedMapEntries(gotSeq)
			if !reflect.DeepEqual(keysA, keysB) {
				t.Fatalf("keys mismatch:\nSetSmallBatch=%v\nSeq=          %v", keysA, keysB)
			}
			if len(outValsA) != len(outValsB) {
				t.Fatalf("values len mismatch: %d vs %d", len(outValsA), len(outValsB))
			}

			// Verify last-write-wins for every key in batchKeys.
			lastIdx := make(map[int]int, len(sc.batchKeys))
			for i, k := range sc.batchKeys {
				lastIdx[k] = i
			}
			for k, idx := range lastIdx {
				v, ok := gotBatch.Get(k)
				if !ok || v != batchValsA[idx] {
					t.Fatalf("Get(%d) = (%p, %t), want (%p, true)", k, v, ok, batchValsA[idx])
				}
			}

			if baseA != nil {
				if baseA.Len() != len(sc.baseKeys) {
					t.Fatalf("baseA mutated: len=%d want=%d", baseA.Len(), len(sc.baseKeys))
				}
				if gotBatch.tree.isoid == baseA.tree.isoid {
					t.Fatal("SetSmallBatch reused base isoid")
				}
				if baseA.tree.root != nil && gotBatch.tree.root == baseA.tree.root {
					t.Fatal("SetSmallBatch aliased base root node")
				}
			}

			// Verify zero-mutation fork from SetSmallBatch result shares root cleanly.
			forkB, forkLease := ownedTestBuilder(t, gotBatch, 0)
			forked := forkB.Seal()
			finishOwnedTest(t, &gotBatch)
			finishOwnedTest(t, &forked)
			if forkLease.closed != 1 {
				t.Fatalf("forkLease.closed = %d, want 1", forkLease.closed)
			}
			for i, l := range batchLeases {
				if l.closed != 1 {
					t.Fatalf("batchLeases[%d].closed = %d, want 1", i, l.closed)
				}
			}
			if baseA != nil {
				finishOwnedTest(t, &baseA)
				if baseLeaseA.closed != 1 {
					t.Fatalf("baseLeaseA.closed = %d, want 1", baseLeaseA.closed)
				}
			}
			for i, v := range valsA {
				if v.refs != 0 || v.destroys != 1 {
					t.Fatalf("valsA[%d] refs=%d destroys=%d", i, v.refs, v.destroys)
				}
			}
			for i, v := range batchValsA {
				if v.refs != 0 {
					t.Fatalf("batchValsA[%d] leaked refs=%d", i, v.refs)
				}
				if lastIdx[sc.batchKeys[i]] == i && v.destroys != 1 {
					t.Fatalf("winning batchValsA[%d] destroys=%d, want 1", i, v.destroys)
				}
			}

			finishOwnedTest(t, &gotSeq)
			if baseB != nil {
				finishOwnedTest(t, &baseB)
				if baseLeaseB.closed != 1 {
					t.Fatalf("baseLeaseB.closed = %d, want 1", baseLeaseB.closed)
				}
			}
			for i, l := range seqLeases {
				if l.closed != 1 {
					t.Fatalf("seqLeases[%d].closed = %d, want 1", i, l.closed)
				}
			}
			for i, v := range valsB {
				if v.refs != 0 || v.destroys != 1 {
					t.Fatalf("valsB[%d] refs=%d destroys=%d", i, v.refs, v.destroys)
				}
			}
		})
	}
}

func TestW7_1381_OwnedMapSetSmallBatch_CopyValuesFallsBack(t *testing.T) {
	b, err := NewOwnedMapBuilder[int, *copyOwnedValue](nil, 3, copyOwnedLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	v1 := &copyOwnedValue{id: 1}
	v2 := &copyOwnedValue{id: 2}
	v3 := &copyOwnedValue{id: 3}
	for i, v := range []*copyOwnedValue{v1, v2, v3} {
		if err := b.Set(i+1, v); err != nil {
			t.Fatal(err)
		}
	}
	base := b.Seal()
	if !base.tree.copyValues {
		t.Fatal("expected copyValues == true")
	}
	n2 := &copyOwnedValue{id: 20}
	n3 := &copyOwnedValue{id: 30}
	next, err := base.SetSmallBatch([]int{2, 3}, []*copyOwnedValue{n2, n3}, copyOwnedLifetime{}, perfNoopAdmit)
	if err != nil {
		t.Fatalf("SetSmallBatch with copyValues failed: %v", err)
	}
	got1, ok := next.Get(1)
	if !ok || got1 == v1 || got1.id != 1 || got1.copies == 0 {
		t.Fatalf("expected untouched item copied via fallback, got %+v (samePtr=%t)", got1, got1 == v1)
	}
	got2, _ := next.Get(2)
	got3, _ := next.Get(3)
	if got2.id != 20 || got3 != n3 {
		t.Fatalf("unexpected updated copy values: got2=%+v got3=%+v", got2, got3)
	}
	finishGenericOwnedMap(t, next)
	finishGenericOwnedMap(t, base)
}

func TestW7_1381_OwnedMapSetSmallBatch_ErrorsAdmitRefusalAndPartialReleaseFailure(t *testing.T) {
	base, vals, baseLease := w7_1381_buildIntBase(t, []int{10, 20, 30})

	// 1. Invalid inputs and invalid receiver states.
	if _, err := base.SetSmallBatch([]int{10, 20}, []*ownedTestValue{new(ownedTestValue)}, ownedTestLifetime{}, perfNoopAdmit); !errors.Is(err, ErrOwnedMap) {
		t.Fatalf("length mismatch err=%v, want ErrOwnedMap", err)
	}
	if _, err := base.SetSmallBatch([]int{10, 20}, []*ownedTestValue{new(ownedTestValue), new(ownedTestValue)}, nil, perfNoopAdmit); !errors.Is(err, ErrOwnedMap) {
		t.Fatalf("nil lifetime err=%v, want ErrOwnedMap", err)
	}
	if _, err := base.SetSmallBatch([]int{10, 20}, []*ownedTestValue{new(ownedTestValue), new(ownedTestValue)}, ownedTestLifetime{}, nil); !errors.Is(err, ErrOwnedMap) {
		t.Fatalf("nil admit err=%v, want ErrOwnedMap", err)
	}
	var nilMap *OwnedMap[int, *ownedTestValue]
	if got, err := nilMap.SetSmallBatch(nil, nil, ownedTestLifetime{}, perfNoopAdmit); err != nil || got != nil {
		t.Fatalf("nil map + empty keys = (%v, %v), want (nil, nil)", got, err)
	}

	unsealed := &OwnedMap[int, *ownedTestValue]{}
	unsealed.refs.Store(1)
	admitCalled := false
	if _, err := unsealed.SetSmallBatch([]int{1, 2}, []*ownedTestValue{new(ownedTestValue), new(ownedTestValue)}, ownedTestLifetime{}, func(uint64) (OwnedMapLease, error) {
		admitCalled = true
		return perfNoopLease{}, nil
	}); !errors.Is(err, ErrOwnedMap) || admitCalled {
		t.Fatalf("unsealed receiver err=%v admitCalled=%t, want ErrOwnedMap and false", err, admitCalled)
	}

	released := &OwnedMap[int, *ownedTestValue]{}
	released.tree.sealed = true
	released.refs.Store(0)
	if _, err := released.SetSmallBatch([]int{1, 2}, []*ownedTestValue{new(ownedTestValue), new(ownedTestValue)}, ownedTestLifetime{}, func(uint64) (OwnedMapLease, error) {
		admitCalled = true
		return perfNoopLease{}, nil
	}); !errors.Is(err, ErrOwnedMap) || admitCalled {
		t.Fatalf("released receiver err=%v admitCalled=%t, want ErrOwnedMap and false", err, admitCalled)
	}

	// 2. Admit refusal on fast path must leak zero refs and zero leases.
	errCap := errors.New("simulated ErrCOWCapacity")
	c1, c2 := new(ownedTestValue), new(ownedTestValue)
	if out, err := base.SetSmallBatch([]int{10, 20}, []*ownedTestValue{c1, c2}, ownedTestLifetime{}, func(uint64) (OwnedMapLease, error) {
		return nil, errCap
	}); !errors.Is(err, errCap) || out != nil {
		t.Fatalf("fast-path admit refusal returned (%v, %v), want (nil, %v)", out, err, errCap)
	}
	if c1.refs != 0 || c2.refs != 0 || c1.destroys != 0 || c2.destroys != 0 {
		t.Fatalf("candidates modified on fast-path refusal: c1=%+v c2=%+v", c1, c2)
	}
	for i, v := range vals {
		if v.refs != 1 || v.destroys != 0 {
			t.Fatalf("base value %d modified on refusal: %+v", i, v)
		}
	}

	// 3. Admit refusal on fallback path at step 1 and step 2 (nil base + split fallback):
	//    all intermediate maps and leases must be released cleanly.
	for _, failAt := range []int{1, 2} {
		var leases []*ownedTestLease
		call := 0
		cand := []*ownedTestValue{new(ownedTestValue), new(ownedTestValue), new(ownedTestValue)}
		out, err := nilMap.SetSmallBatch([]int{1, 2, 3}, cand, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
			call++
			if call == failAt {
				return nil, errCap
			}
			l := &ownedTestLease{charge: bytes}
			leases = append(leases, l)
			return l, nil
		})
		if !errors.Is(err, errCap) || out != nil {
			t.Fatalf("nil-base fallback failAt=%d got (%v, %v), want (nil, %v)", failAt, out, err, errCap)
		}
		for i, l := range leases {
			if l.closed != 1 {
				t.Fatalf("nil-base fallback failAt=%d lease[%d] leaked (closed=%d)", failAt, i, l.closed)
			}
		}
		for i, v := range cand {
			if v.refs != 0 {
				t.Fatalf("nil-base fallback failAt=%d cand[%d] leaked refs=%d", failAt, i, v.refs)
			}
		}
	}

	// 4. Partial Release failure on fast-path SetSmallBatch result parks exact
	//    failed value, detaches siblings, keeps lease open, and replays error.
	failErr := errors.New("batch-leaf release failure")
	failVal := &ownedTestValue{fail: failErr}
	okVal := new(ownedTestValue)
	batchLease := new(ownedTestLease)
	next, err := base.SetSmallBatch([]int{30, 10}, []*ownedTestValue{failVal, okVal}, ownedTestLifetime{}, func(bytes uint64) (OwnedMapLease, error) {
		batchLease.charge = bytes
		return batchLease, nil
	})
	if err != nil {
		t.Fatalf("SetSmallBatch failed: %v", err)
	}
	finishOwnedTest(t, &base)
	if baseLease.closed != 1 {
		t.Fatalf("baseLease.closed = %d, want 1", baseLease.closed)
	}
	if !next.Release() {
		t.Fatal("expected last ref on next")
	}
	cDone1, err1 := next.Finish()
	cDone1.Complete()
	if !errors.Is(err1, failErr) {
		t.Fatalf("first Finish err=%v, want %v", err1, failErr)
	}
	cDone2, err2 := next.Finish()
	cDone2.Complete()
	if !errors.Is(err2, failErr) {
		t.Fatalf("second Finish err=%v, want %v", err2, failErr)
	}
	if batchLease.closed != 0 {
		t.Fatalf("batchLease closed on partial release failure: %d", batchLease.closed)
	}
	if okVal.refs != 0 || okVal.destroys != 1 || vals[1].refs != 0 || vals[1].destroys != 1 {
		t.Fatalf("siblings not released once: okVal=%+v vals[1]=%+v", okVal, vals[1])
	}
	if failVal.destroys != 1 || next.tree.root.items[2].value != failVal {
		t.Fatal("failed value not parked cleanly")
	}
}

func TestW7_1381_OwnedMapSetSmallBatch_SingleSlabAllocAndRetainBalance(t *testing.T) {
	// Verify exact Retain/Release counts (1 retain per final item, NOT 2x) and
	// <= 1 heap allocation per 2-key single-leaf update (inline slab).
	lt := &w7_1381_countingLifetime{}
	b, err := NewOwnedMapBuilder[string, *ownedTestValue](nil, 2, lt, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	v0, v1 := new(ownedTestValue), new(ownedTestValue)
	if err := b.Set("accounts", v0); err != nil {
		t.Fatal(err)
	}
	if err := b.Set("transfers", v1); err != nil {
		t.Fatal(err)
	}
	base := b.Seal()
	defer func() {
		if !base.Release() {
			t.Fatal("unexpected extra base ref")
		}
		comp, err := base.Finish()
		if err != nil {
			t.Fatal(err)
		}
		comp.Complete()
		if v0.refs != 0 || v1.refs != 0 || v0.destroys != 1 || v1.destroys != 1 {
			t.Fatalf("base values unbalanced: v0=%+v v1=%+v", v0, v1)
		}
	}()

	lt.retains.Store(0)
	lt.releases.Store(0)
	r0, r1 := new(ownedTestValue), new(ownedTestValue)
	keys := []string{"transfers", "accounts"}
	vals := []*ownedTestValue{r1, r0}

	next, err := base.SetSmallBatch(keys, vals, lt, perfNoopAdmit)
	if err != nil {
		t.Fatal(err)
	}
	if got := lt.retains.Load(); got != 2 {
		t.Fatalf("2-key SetSmallBatch retains = %d, want 2 (1 per final item, zero throwaway slab)", got)
	}
	if got := lt.releases.Load(); got != 0 {
		t.Fatalf("2-key SetSmallBatch unexpected intermediate releases = %d, want 0", got)
	}
	if !next.Release() {
		t.Fatal("unexpected extra next ref")
	}
	comp, err := next.Finish()
	if err != nil {
		t.Fatal(err)
	}
	comp.Complete()
	if got := lt.releases.Load(); got != 2 {
		t.Fatalf("releases after Finish = %d, want 2", got)
	}
	if r0.refs != 0 || r1.refs != 0 || r0.destroys != 1 || r1.destroys != 1 {
		t.Fatalf("replacement values unbalanced: r0=%+v r1=%+v", r0, r1)
	}

	// Single-slab allocation budget check for 2-key update on 2-item map (<= inline cap 4).
	allocs := testing.AllocsPerRun(200, func() {
		m, err := base.SetSmallBatch(keys, vals, w7_1381_noopValLifetime{}, perfNoopAdmit)
		if err != nil {
			t.Fatal(err)
		}
		if !m.Release() {
			t.Fatal("unexpected extra ref")
		}
		done, err := m.Finish()
		if err != nil {
			t.Fatal(err)
		}
		done.Complete()
	})
	if allocs > 1 {
		t.Fatalf("2-key single-leaf SetSmallBatch allocs/op = %.2f, want <= 1", allocs)
	}
}

type w7_1381_noopValLifetime struct{}

func (w7_1381_noopValLifetime) Retain(*ownedTestValue) {}
func (w7_1381_noopValLifetime) Release(*ownedTestValue) (OwnedMapCompletion, error) {
	return OwnedMapCompletion{}, nil
}

func BenchmarkOwnedMapSetSmallBatch_2Keys(b *testing.B) {
	for _, count := range []int{2, 4, 8} {
		// String keys (mirrors base.names: "accounts", "transfers", ...)
		strKeys := make([]string, count)
		strVals := make([]perfOwnedValue, count)
		sb, err := NewOwnedMapBuilder[string, *perfOwnedValue](nil, count, perfOwnedLifetime{}, perfNoopAdmit)
		if err != nil {
			b.Fatal(err)
		}
		for i := 0; i < count; i++ {
			strKeys[i] = fmt.Sprintf("collection_%02d", i)
			if err := sb.Set(strKeys[i], &strVals[i]); err != nil {
				b.Fatal(err)
			}
		}
		strBase := sb.Seal()
		b.Cleanup(func() {
			strBase.Release()
			done, _ := strBase.Finish()
			done.Complete()
		})
		updStrKeys := []string{strKeys[count-1], strKeys[0]}
		var repA, repB perfOwnedValue
		updVals := []*perfOwnedValue{&repA, &repB}
		lifetime := perfOwnedLifetime{}

		b.Run(fmt.Sprintf("String/Len%d/SetSingleSeq", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := w7_1381_setSingleSequential(strBase, updStrKeys, updVals, lifetime, perfNoopAdmit)
				if err != nil {
					b.Fatal(err)
				}
				if !next.Release() {
					b.Fatal("unexpected extra ref")
				}
				done, err := next.Finish()
				if err != nil {
					b.Fatal(err)
				}
				done.Complete()
			}
		})

		b.Run(fmt.Sprintf("String/Len%d/SetSmallBatch", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := strBase.SetSmallBatch(updStrKeys, updVals, lifetime, perfNoopAdmit)
				if err != nil {
					b.Fatal(err)
				}
				if !next.Release() {
					b.Fatal("unexpected extra ref")
				}
				done, err := next.Finish()
				if err != nil {
					b.Fatal(err)
				}
				done.Complete()
			}
		})

		// Uint64 keys (mirrors base.collections & base.pending)
		u64Vals := make([]perfOwnedValue, count)
		ub, err := NewOwnedMapBuilder[uint64, *perfOwnedValue](nil, count, perfOwnedLifetime{}, perfNoopAdmit)
		if err != nil {
			b.Fatal(err)
		}
		for i := 0; i < count; i++ {
			if err := ub.Set(uint64(i+1), &u64Vals[i]); err != nil {
				b.Fatal(err)
			}
		}
		u64Base := ub.Seal()
		b.Cleanup(func() {
			u64Base.Release()
			done, _ := u64Base.Finish()
			done.Complete()
		})
		updU64Keys := []uint64{uint64(count), 1}

		b.Run(fmt.Sprintf("Uint64/Len%d/SetSingleSeq", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := w7_1381_setSingleSequential(u64Base, updU64Keys, updVals, lifetime, perfNoopAdmit)
				if err != nil {
					b.Fatal(err)
				}
				if !next.Release() {
					b.Fatal("unexpected extra ref")
				}
				done, err := next.Finish()
				if err != nil {
					b.Fatal(err)
				}
				done.Complete()
			}
		})

		b.Run(fmt.Sprintf("Uint64/Len%d/SetSmallBatch", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, err := u64Base.SetSmallBatch(updU64Keys, updVals, lifetime, perfNoopAdmit)
				if err != nil {
					b.Fatal(err)
				}
				if !next.Release() {
					b.Fatal("unexpected extra ref")
				}
				done, err := next.Finish()
				if err != nil {
					b.Fatal(err)
				}
				done.Complete()
			}
		})
	}
}
