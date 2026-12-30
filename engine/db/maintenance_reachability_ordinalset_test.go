package db

import (
	"reflect"
	"testing"

	"treedb.dev/internal/ordinalset"
)

// TestMaintenanceReachability_OrdinalSetMultiRootParity verifies exact parity
// between map[uint32]struct{} and ordinalset-backed u32SegmentSet unioning
// across 256 roots x 512 segments spanning both low value_vlog IDs and
// high-bit leaf_vlog uint32 fileIDs.
func TestMaintenanceReachability_OrdinalSetMultiRootParity(t *testing.T) {
	const (
		numRoots       = 256
		segsPerRoot    = 512
		leafLaneBitU32 = uint32(1) << 31
	)
	want := make(map[uint32]struct{})
	var union u32SegmentSet
	defer union.reset()

	for r := 0; r < numRoots; r++ {
		var rootSet u32SegmentSet
		for s := 0; s < segsPerRoot; s++ {
			id := uint32((r*13 + s) & 0x3fff)
			if s&1 == 1 {
				id |= leafLaneBitU32
			}
			want[id] = struct{}{}
			rootSet.add(id)
		}
		snap, err := rootSet.snapshot()
		if err != nil {
			t.Fatalf("root %d snapshot: %v", r, err)
		}
		if err := union.mergeSet(snap); err != nil {
			t.Fatalf("root %d mergeSet: %v", r, err)
		}
		rootSet.reset()
	}

	got, err := union.toMap()
	if err != nil {
		t.Fatalf("union.toMap: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("multi-root segment set mismatch: got=%d want=%d", len(got), len(want))
	}

	// Verify mergeU32SegmentMapsViaOrdinalSet preserves parity across lane boundaries
	// without mutating input maps.
	a := map[uint32]struct{}{1: {}, 7: {}, leafLaneBitU32 | 3: {}}
	b := map[uint32]struct{}{7: {}, 42: {}, leafLaneBitU32 | 99: {}}
	merged, err := mergeU32SegmentMapsViaOrdinalSet(a, b)
	if err != nil {
		t.Fatalf("mergeU32SegmentMapsViaOrdinalSet: %v", err)
	}
	if len(a) != 3 || len(b) != 3 {
		t.Fatalf("input maps mutated: len(a)=%d len(b)=%d", len(a), len(b))
	}
	wantMerged := map[uint32]struct{}{1: {}, 7: {}, 42: {}, leafLaneBitU32 | 3: {}, leafLaneBitU32 | 99: {}}
	if !reflect.DeepEqual(merged, wantMerged) {
		t.Fatalf("merged=%v want=%v", merged, wantMerged)
	}
}

func BenchmarkMaintenanceReachabilityMultiRootUnion(b *testing.B) {
	const (
		numRoots       = 256
		segsPerRoot    = 512
		leafLaneBitU32 = uint32(1) << 31
	)
	rootMaps := make([]map[uint32]struct{}, numRoots)
	rootSets := make([]*ordinalset.Set, numRoots)
	for r := 0; r < numRoots; r++ {
		m := make(map[uint32]struct{}, segsPerRoot)
		var rs u32SegmentSet
		for s := 0; s < segsPerRoot; s++ {
			id := uint32((r*13 + s) & 0x3fff)
			if s&1 == 1 {
				id |= leafLaneBitU32
			}
			m[id] = struct{}{}
			rs.add(id)
		}
		rootMaps[r] = m
		snap, err := rs.snapshot()
		if err != nil {
			b.Fatal(err)
		}
		rootSets[r] = snap.Clone()
		rs.reset()
	}
	defer func() {
		for _, s := range rootSets {
			ordinalset.ReleaseSet(s)
		}
	}()

	b.Run("MapUnion", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			acc := make(map[uint32]struct{})
			for r := 0; r < numRoots; r++ {
				for id := range rootMaps[r] {
					acc[id] = struct{}{}
				}
			}
			if len(acc) == 0 {
				b.Fatal("empty")
			}
		}
	})

	b.Run("OrdinalSetOr", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			acc := ordinalset.Empty()
			var dst *ordinalset.Set
			for r := 0; r < numRoots; r++ {
				next := ordinalset.Or(dst, acc, rootSets[r])
				if acc != next {
					dst = acc
					acc = next
				}
			}
			if acc.Count() == 0 {
				b.Fatal("empty")
			}
			ordinalset.ReleaseSet(acc)
			if dst != nil {
				ordinalset.ReleaseSet(dst)
			}
		}
	})
}
