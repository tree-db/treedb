package collections

import (
	"testing"
	"unsafe"
)

func TestW41_5_ClearAndPromotePooledBatchSliceWithPool(t *testing.T) {
	type elem struct {
		p *int
	}
	v1, v2, v3, v4 := 1, 2, 3, 4
	const maxCap = nativeJSONTxnBatchStrongMinCap + 64
	newPool := func() nativeBatchSliceStrongPool[elem] {
		return nativeBatchSliceStrongPool[elem]{
			minCap:         nativeJSONTxnBatchStrongMinCap,
			maxCap:         maxCap,
			maxBytes:       1 << 20,
			globalMaxBytes: 1 << 20,
			elemSize:       int64(unsafe.Sizeof(elem{})),
		}
	}

	t.Run("unpooled_skips_clear_and_drops_overflow", func(t *testing.T) {
		pool := newPool()
		base := make([]elem, 2, 4)
		base[0] = elem{p: &v1}
		base[1] = elem{p: &v2}
		used := 2
		ov := make([]elem, 3, nativeJSONTxnBatchStrongMinCap+16)
		ov[0], ov[1], ov[2] = elem{p: &v1}, elem{p: &v2}, elem{p: &v3}
		overflow := [][]elem{ov}

		clearAndPromotePooledBatchSliceWithPool(false, &base, &used, &overflow, &pool, maxCap)

		if used != 0 || len(base) != 0 {
			t.Fatalf("expected base cleared and reset, got used=%d len=%d", used, len(base))
		}
		if base[:2][0].p != nil || base[:2][1].p != nil {
			t.Fatal("expected retained base elements to be zeroed")
		}
		if overflow != nil {
			t.Fatalf("expected overflow dropped, got len=%d", len(overflow))
		}
		// Unpooled overflow must NOT be cleared before dropping to GC.
		if ov[0].p != &v1 || ov[1].p != &v2 || ov[2].p != &v3 {
			t.Fatalf("expected unpooled overflow elements untouched, got %+v", ov)
		}
		if got := pool.get(nativeJSONTxnBatchStrongMinCap + 16); got != nil {
			t.Fatalf("expected unpooled overflow not returned to strongPool, got cap=%d", cap(got))
		}
	})

	t.Run("pooled_oversized_skips_clear_and_drops_overflow", func(t *testing.T) {
		pool := newPool()
		base := make([]elem, 0, 8)
		used := 0
		ovBig := make([]elem, 2, maxCap+1)
		ovBig[0], ovBig[1] = elem{p: &v1}, elem{p: &v2}
		overflow := [][]elem{ovBig}

		clearAndPromotePooledBatchSliceWithPool(true, &base, &used, &overflow, &pool, maxCap)

		if overflow != nil {
			t.Fatalf("expected overflow dropped, got len=%d", len(overflow))
		}
		if cap(base) != 8 {
			t.Fatalf("expected base cap unchanged (8), got %d", cap(base))
		}
		if ovBig[0].p != &v1 || ovBig[1].p != &v2 {
			t.Fatalf("expected oversized overflow elements untouched, got %+v", ovBig)
		}
		if got := pool.get(maxCap + 1); got != nil {
			t.Fatalf("expected oversized overflow not returned to strongPool, got cap=%d", cap(got))
		}
	})

	t.Run("pooled_small_non_promoted_skips_clear", func(t *testing.T) {
		pool := newPool()
		smallCap := nativeJSONTxnBatchStrongMinCap - 1
		base := make([]elem, 0, smallCap+4)
		used := 0
		ovSmall := make([]elem, 2, smallCap)
		ovSmall[0], ovSmall[1] = elem{p: &v3}, elem{p: &v4}
		overflow := [][]elem{ovSmall}

		clearAndPromotePooledBatchSliceWithPool(true, &base, &used, &overflow, &pool, maxCap)

		if overflow != nil {
			t.Fatalf("expected overflow dropped, got len=%d", len(overflow))
		}
		if ovSmall[0].p != &v3 || ovSmall[1].p != &v4 {
			t.Fatalf("expected non-promoted below-minCap overflow untouched, got %+v", ovSmall)
		}
	})

	t.Run("pooled_promotes_largest_and_returns_displaced_to_strong_pool_cleared", func(t *testing.T) {
		pool := newPool()
		oldCap := nativeJSONTxnBatchStrongMinCap
		ov1Cap := oldCap + 8
		ov2Cap := oldCap + 16
		ov3Cap := oldCap + 4

		base := make([]elem, 1, oldCap)
		base[0] = elem{p: &v1}
		used := 1

		ov1 := make([]elem, 2, ov1Cap)
		ov1[0], ov1[1] = elem{p: &v1}, elem{p: &v2}
		ov2 := make([]elem, 2, ov2Cap)
		ov2[0], ov2[1] = elem{p: &v2}, elem{p: &v3}
		ov3 := make([]elem, 2, ov3Cap)
		ov3[0], ov3[1] = elem{p: &v3}, elem{p: &v4}

		ov1Ptr := &ov1[:1][0]
		ov2Ptr := &ov2[:1][0]
		ov3Ptr := &ov3[:1][0]
		oldPtr := &base[:1][0]

		overflow := [][]elem{ov1, ov2, ov3}
		clearAndPromotePooledBatchSliceWithPool(true, &base, &used, &overflow, &pool, maxCap)

		if used != 0 || len(base) != 0 || overflow != nil {
			t.Fatalf("unexpected post state: used=%d len=%d overflow=%v", used, len(base), overflow)
		}
		// Largest (ov2) must be promoted into base and cleared.
		if &base[:1][0] != ov2Ptr || cap(base) != ov2Cap {
			t.Fatalf("expected ov2 promoted into base, got cap=%d", cap(base))
		}
		for i, e := range base[:ov2Cap] {
			if e.p != nil {
				t.Fatalf("promoted base[%d] not cleared: %+v", i, e)
			}
		}
		// ov1 (displaced promoted), ov3 (returned directly), and old base must all be cleared.
		for name, s := range map[string][]elem{"ov1": ov1, "ov3": ov3} {
			for i, e := range s {
				if e.p != nil {
					t.Fatalf("%s[%d] not cleared before strongPool return: %+v", name, i, e)
				}
			}
		}
		// Verify strongPool holds the cleared backing slices (ov1, ov3, old base).
		seen := map[*elem]bool{}
		for {
			got := pool.get(oldCap)
			if got == nil {
				break
			}
			for i, e := range got[:cap(got)] {
				if e.p != nil {
					t.Fatalf("strongPool slice element %d not cleared: %+v", i, e)
				}
			}
			seen[&got[:1][0]] = true
		}
		if !seen[ov1Ptr] || !seen[ov3Ptr] || !seen[oldPtr] {
			t.Fatalf("expected displaced ov1, ov3, and old base in strongPool; seen ov1=%v ov3=%v old=%v",
				seen[ov1Ptr], seen[ov3Ptr], seen[oldPtr])
		}
	})
}
