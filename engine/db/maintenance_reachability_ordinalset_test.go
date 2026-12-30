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

func BenchmarkMaintenanceReachabilityPerRootMapBuild(b *testing.B) {
	const (
		numRoots       = 64
		segsPerRoot    = 512
		leafLaneBitU32 = uint32(1) << 31
	)
	streams := make([][]uint32, numRoots)
	for r := 0; r < numRoots; r++ {
		ids := make([]uint32, segsPerRoot*2)
		for s := 0; s < segsPerRoot; s++ {
			id := uint32((r*13 + s) & 0x3fff)
			if s&1 == 1 {
				id |= leafLaneBitU32
			}
			// Include duplicate arrivals to mirror real leaf/vlog page walks.
			ids[s*2] = id
			ids[s*2+1] = id
		}
		streams[r] = ids
	}

	b.Run("DirectMapAccumulator", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out := make([]map[uint32]struct{}, numRoots)
			for r := 0; r < numRoots; r++ {
				m := make(map[uint32]struct{})
				for _, id := range streams[r] {
					m[id] = struct{}{}
				}
				out[r] = m
			}
			if len(out[0]) == 0 {
				b.Fatal("empty")
			}
		}
	})

	b.Run("OrdinalSetAddToMapReset", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out := make([]map[uint32]struct{}, numRoots)
			var rs u32SegmentSet
			for r := 0; r < numRoots; r++ {
				for _, id := range streams[r] {
					rs.add(id)
				}
				m, err := rs.toMap()
				if err != nil {
					b.Fatal(err)
				}
				rs.reset()
				out[r] = m
			}
			if len(out[0]) == 0 {
				b.Fatal("empty")
			}
		}
	})
}
