package rootpublication

import (
	"fmt"
	"testing"

	"treedb.dev/internal/retainedalloc"
)

func makeBenchObligations(count int, field ReachabilityField, unsorted bool) []StableLogicalObligation {
	out := make([]StableLogicalObligation, count)
	for i := range count {
		idx := i
		if unsorted {
			// Deterministic permutation via modular stride coprime to 1000/10000.
			idx = (i*7919 + 104729) % count
		}
		var digest [32]byte
		digest[0] = byte(idx)
		digest[1] = byte(idx >> 8)
		digest[2] = byte(idx >> 16)
		digest[3] = 1
		out[i] = StableLogicalObligation{
			Class:        "pack",
			Kind:         "column-asset",
			Namespace:    "bench-ns",
			Generation:   1,
			PartID:       uint64(idx / 64),
			FileID:       uint64(idx + 1),
			Offset:       int64(idx * 4096),
			Length:       4096,
			Checksum:     uint32(idx + 1),
			Reachability: field,
			Digest:       digest,
		}
	}
	return out
}

func makeBenchObligationsMultiField(count int, fields []ReachabilityField, unsorted bool) []StableLogicalObligation {
	out := make([]StableLogicalObligation, count)
	for i := range count {
		idx := i
		if unsorted {
			idx = (i*7919 + 104729) % count
		}
		field := fields[idx%len(fields)]
		var digest [32]byte
		digest[0] = byte(idx)
		digest[1] = byte(idx >> 8)
		digest[2] = byte(idx >> 16)
		digest[3] = 2
		out[i] = StableLogicalObligation{
			Class:        "pack",
			Kind:         "column-asset",
			Namespace:    "bench-ns",
			Generation:   1,
			PartID:       uint64(idx / 64),
			FileID:       uint64(idx + 1),
			Offset:       int64(idx * 4096),
			Length:       4096,
			Checksum:     uint32(idx + 1),
			Reachability: field,
			Digest:       digest,
		}
	}
	return out
}

func BenchmarkNormalizeStableLogicalObligations(b *testing.B) {
	field := ReachabilityColumnManifest
	for _, n := range []int{1000, 10000} {
		for _, unsorted := range []bool{false, true} {
			mode := "sorted"
			if unsorted {
				mode = "unsorted"
			}
			src := makeBenchObligations(n, field, unsorted)
			b.Run(fmt.Sprintf("n=%d/%s", n, mode), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					got, err := normalizeStableLogicalObligations(src, field)
					if err != nil {
						b.Fatal(err)
					}
					if len(got) != n {
						b.Fatalf("len=%d want %d", len(got), n)
					}
				}
			})
		}
	}
}

func BenchmarkNormalizeStableLogicalObligationRequirements(b *testing.B) {
	singleField := []ReachabilityField{ReachabilityColumnManifest}
	multiFields := []ReachabilityField{
		ReachabilityColumnManifest,
		ReachabilityTypedColumnValue,
		ReachabilityTypedColumnCode,
	}
	for _, n := range []int{1000, 10000} {
		for _, unsorted := range []bool{false, true} {
			mode := "sorted"
			if unsorted {
				mode = "unsorted"
			}
			singleSrc := makeBenchObligations(n, singleField[0], unsorted)
			b.Run(fmt.Sprintf("single/n=%d/%s", n, mode), func(b *testing.B) {
				req := StableLogicalObligationRequirements{
					ScopedFields: singleField,
					Obligations:  singleSrc,
				}
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					got, err := NormalizeStableLogicalObligationRequirements(req)
					if err != nil {
						b.Fatal(err)
					}
					if len(got.Obligations) != n {
						b.Fatalf("len=%d want %d", len(got.Obligations), n)
					}
				}
			})
			multiSrc := makeBenchObligationsMultiField(n, multiFields, unsorted)
			b.Run(fmt.Sprintf("multi/n=%d/%s", n, mode), func(b *testing.B) {
				req := StableLogicalObligationRequirements{
					ScopedFields: multiFields,
					Obligations:  multiSrc,
				}
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					got, err := NormalizeStableLogicalObligationRequirements(req)
					if err != nil {
						b.Fatal(err)
					}
					if len(got.Obligations) != n {
						b.Fatalf("len=%d want %d", len(got.Obligations), n)
					}
				}
			})
		}
	}
}

func BenchmarkBuildOwnedResourceObligationIndex(b *testing.B) {
	field := ReachabilityColumnManifest
	for _, n := range []int{1000, 10000} {
		var owner retainedalloc.Owner
		owner.Initialize(0)
		src := makeBenchObligations(n, field, false)
		backing, err := newResourceObligationBacking(&owner, src, field)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("fromBacking/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				root, err := buildOwnedResourceObligationIndex(backing, &owner)
				if err != nil {
					b.Fatal(err)
				}
				releaseOwnedResourceObligationIndex(root)
			}
		})
		refs := make([]ownedObligationRef, len(backing.values))
		for i, v := range backing.values {
			refs[i] = ownedObligationRef{
				backing:    backing,
				ordinal:    i,
				key:        stableLogicalObligationKey(v),
				obligation: v,
			}
		}
		b.Run(fmt.Sprintf("fromRefs/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				root, err := buildOwnedResourceObligationIndexFromRefs(refs, &owner)
				if err != nil {
					b.Fatal(err)
				}
				releaseOwnedResourceObligationIndex(root)
			}
		})
		backing.release()
	}
}

func BenchmarkOwnedObligationRefScratch(b *testing.B) {
	field := ReachabilityColumnManifest
	for _, n := range []int{1000, 10000} {
		var owner retainedalloc.Owner
		owner.Initialize(0)
		src := makeBenchObligations(n, field, false)
		refs := make([]ownedObligationRef, len(src))
		for i, v := range src {
			refs[i] = ownedObligationRef{
				ordinal:    i,
				key:        stableLogicalObligationKey(v),
				obligation: v,
			}
		}
		b.Run(fmt.Sprintf("grow/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				scratch := ownedObligationRefScratch{owner: &owner}
				for j := range refs {
					if err := scratch.append(refs[j]); err != nil {
						b.Fatal(err)
					}
				}
				scratch.close()
			}
		})
		b.Run(fmt.Sprintf("reserve/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				scratch := ownedObligationRefScratch{owner: &owner}
				if err := scratch.reserve(len(refs)); err != nil {
					b.Fatal(err)
				}
				for j := range refs {
					if err := scratch.append(refs[j]); err != nil {
						b.Fatal(err)
					}
				}
				scratch.close()
			}
		})
	}
}
