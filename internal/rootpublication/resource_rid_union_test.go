package rootpublication

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"testing"
)

func naiveExactRIDDigest(values []uint64) [32]byte {
	h := sha256.New()
	var raw [8]byte
	for _, rid := range values {
		binary.LittleEndian.PutUint64(raw[:], rid)
		_, _ = h.Write(raw[:])
	}
	var out [32]byte
	h.Sum(out[:0])
	return out
}

func TestExactRIDSummaryChunkBoundariesBitIdentical(t *testing.T) {
	lengths := []int{0, 1, 2, 7, 8, 63, 64, 65, 127, 128, 129, 255, 256, 257, 1024, 4096}
	for _, n := range lengths {
		values := make([]uint64, n)
		for i := range values {
			values[i] = uint64(i)*3 + 1
		}
		if n >= 2 {
			values[0] = 0
			values[n-1] = math.MaxUint64 - 1
		}
		got := exactRIDSummary(values)
		if got.RIDCount != uint64(n) {
			t.Fatalf("len=%d: RIDCount=%d want %d", n, got.RIDCount, n)
		}
		if n == 0 {
			if got.RIDMin != 0 || got.RIDMax != 0 || got.MaxRID != 0 || got.RIDSetDigest != ([32]byte{}) {
				t.Fatalf("len=0: got %+v", got)
			}
			continue
		}
		wantDigest := naiveExactRIDDigest(values)
		if got.RIDMin != values[0] || got.RIDMax != values[n-1] || got.MaxRID != values[n-1] || got.RIDSetDigest != wantDigest {
			t.Fatalf("len=%d: got=%+v want min=%d max=%d digest=%x", n, got, values[0], values[n-1], wantDigest)
		}
		frontier := NewRIDFrontier(values)
		if frontier.RIDCount != got.RIDCount || frontier.RIDMin != got.RIDMin || frontier.RIDMax != got.RIDMax ||
			frontier.MaxRID != got.MaxRID || frontier.RIDSetDigest != got.RIDSetDigest {
			t.Fatalf("len=%d: NewRIDFrontier=%+v want %+v", n, frontier, got)
		}
		if err := validateDurableFrontier(frontier); err != nil {
			t.Fatalf("len=%d: validateDurableFrontier: %v", n, err)
		}
	}
}

func newRIDFixtureSet(t testing.TB, file *os.File, digest [32]byte, fileID uint64, frontier DurableFrontier) *StableResourceSet {
	t.Helper()
	var objectID [16]byte
	binary.LittleEndian.PutUint64(objectID[:], fileID)
	token, err := NewStableResourceToken(StableResourceSpec{
		Kind:                   ResourceCommandWALExternalRID,
		LogicalLane:            "wal",
		ResourceID:             fmt.Sprintf("seg-%03d", fileID),
		Generation:             1,
		DiagnosticPath:         fmt.Sprintf("maindb/value_vlog/%06d.vlog", fileID),
		File:                   file,
		Frontier:               frontier,
		Digest:                 digest,
		Reachability:           ReachabilityCommandWALExternalRIDFence,
		StableIdentityOverride: StableIdentity{Platform: "rid-union-test", ObjectID: objectID},
	})
	if err != nil {
		t.Fatalf("NewStableResourceToken: %v", err)
	}
	builder := NewStableResourceSetBuilder(ReachabilityCommandWALExternalRIDFence)
	if err := builder.Add(token); err != nil {
		builder.Abandon()
		t.Fatalf("builder.Add: %v", err)
	}
	set, err := builder.Freeze()
	if err != nil {
		builder.Abandon()
		t.Fatalf("builder.Freeze: %v", err)
	}
	return set
}

func TestUnionStableResourceSetsRIDParity(t *testing.T) {
	file := writeStableResourceFixture(t, t.TempDir(), "rid-union.vlog", "0123456789abcdef0123456789abcdef")
	digest := sha256.Sum256([]byte("rid-union-header"))

	type caseSpec struct {
		name      string
		numFiles  int
		buildSets func() (sets []*StableResourceSet, wantRIDs map[uint64][]uint64, wantBytes map[uint64]uint64, wantLSN map[uint64]uint64)
	}

	cases := []caseSpec{
		{
			name:     "monotonic-disjoint-linear",
			numFiles: 2,
			buildSets: func() ([]*StableResourceSet, map[uint64][]uint64, map[uint64]uint64, map[uint64]uint64) {
				const batches = 200
				const perBatch = 32
				sets := make([]*StableResourceSet, 0, batches*2)
				wantRIDs := map[uint64][]uint64{}
				wantBytes := map[uint64]uint64{}
				wantLSN := map[uint64]uint64{}
				for b := 0; b < batches; b++ {
					for f := uint64(1); f <= 2; f++ {
						rids := make([]uint64, perBatch)
						base := uint64(b*perBatch) + f*1000000
						for j := range rids {
							rids[j] = base + uint64(j) + 1
						}
						fr := NewRIDFrontier(rids)
						fr.Bytes = uint64((b % 16) + 1)
						fr.MaxLSN = uint64(b*2 + int(f))
						sets = append(sets, newRIDFixtureSet(t, file, digest, f, fr))
						wantRIDs[f] = append(wantRIDs[f], rids...)
						if fr.Bytes > wantBytes[f] {
							wantBytes[f] = fr.Bytes
						}
						if fr.MaxLSN > wantLSN[f] {
							wantLSN[f] = fr.MaxLSN
						}
					}
				}
				return sets, wantRIDs, wantBytes, wantLSN
			},
		},
		{
			name:     "reverse-and-overlapping-past-compaction-threshold",
			numFiles: 1,
			buildSets: func() ([]*StableResourceSet, map[uint64][]uint64, map[uint64]uint64, map[uint64]uint64) {
				const batches = 160
				const perBatch = 64
				sets := make([]*StableResourceSet, 0, batches)
				wantRIDs := map[uint64][]uint64{}
				wantBytes := map[uint64]uint64{}
				wantLSN := map[uint64]uint64{}
				for b := batches - 1; b >= 0; b-- {
					rids := make([]uint64, perBatch)
					// Overlapping windows of stride 16 in reverse order (triggers periodic compaction).
					base := uint64(b * 16)
					for j := range rids {
						rids[j] = base + uint64(j) + 1
					}
					fr := NewRIDFrontier(rids)
					fr.Bytes = uint64((b % 16) + 1)
					fr.MaxLSN = uint64(b + 10)
					sets = append(sets, newRIDFixtureSet(t, file, digest, 1, fr))
					wantRIDs[1] = append(wantRIDs[1], rids...)
					if fr.Bytes > wantBytes[1] {
						wantBytes[1] = fr.Bytes
					}
					if fr.MaxLSN > wantLSN[1] {
						wantLSN[1] = fr.MaxLSN
					}
				}
				return sets, wantRIDs, wantBytes, wantLSN
			},
		},
		{
			name:     "identical-and-empty-interleaved",
			numFiles: 3,
			buildSets: func() ([]*StableResourceSet, map[uint64][]uint64, map[uint64]uint64, map[uint64]uint64) {
				sets := make([]*StableResourceSet, 0, 12)
				wantRIDs := map[uint64][]uint64{}
				wantBytes := map[uint64]uint64{}
				wantLSN := map[uint64]uint64{}
				// File 1: empty first, then non-empty, then identical, then empty.
				f1Rids := []uint64{10, 20, 30}
				for i, fr := range []DurableFrontier{
					{Bytes: 2, MaxLSN: 1},
					func() DurableFrontier { f := NewRIDFrontier(f1Rids); f.Bytes = 6; f.MaxLSN = 2; return f }(),
					func() DurableFrontier { f := NewRIDFrontier(f1Rids); f.Bytes = 4; f.MaxLSN = 5; return f }(),
					{Bytes: 9, MaxLSN: 3},
				} {
					sets = append(sets, newRIDFixtureSet(t, file, digest, 1, fr))
					if i == 1 {
						wantRIDs[1] = append(wantRIDs[1], f1Rids...)
					}
				}
				wantBytes[1], wantLSN[1] = 9, 5
				// File 2: identical sets repeated.
				f2Rids := []uint64{7, 14, 21, 28}
				for i := 0; i < 4; i++ {
					fr := NewRIDFrontier(f2Rids)
					fr.Bytes = uint64(i + 1)
					fr.MaxLSN = uint64(10 + i)
					sets = append(sets, newRIDFixtureSet(t, file, digest, 2, fr))
				}
				wantRIDs[2] = append(wantRIDs[2], f2Rids...)
				wantBytes[2], wantLSN[2] = 4, 13
				// File 3: empty only.
				for i := 0; i < 3; i++ {
					sets = append(sets, newRIDFixtureSet(t, file, digest, 3, DurableFrontier{Bytes: uint64(i + 1), MaxLSN: uint64(i + 2)}))
				}
				wantBytes[3], wantLSN[3] = 3, 4
				return sets, wantRIDs, wantBytes, wantLSN
			},
		},
		{
			name:     "indexed-lookup-24-files",
			numFiles: 24,
			buildSets: func() ([]*StableResourceSet, map[uint64][]uint64, map[uint64]uint64, map[uint64]uint64) {
				const numFiles = 24
				const batches = 8
				sets := make([]*StableResourceSet, 0, numFiles*batches)
				wantRIDs := map[uint64][]uint64{}
				wantBytes := map[uint64]uint64{}
				wantLSN := map[uint64]uint64{}
				for b := 0; b < batches; b++ {
					for f := uint64(1); f <= numFiles; f++ {
						var rids []uint64
						if f%2 == 0 {
							// Monotonic ascending
							rids = []uint64{uint64(b*10 + 1), uint64(b*10 + 3), uint64(b*10 + 5)}
						} else {
							// Out-of-order overlapping
							base := uint64((batches - 1 - b) * 2)
							rids = []uint64{base + 1, base + 2, base + 3, base + 4}
						}
						fr := NewRIDFrontier(rids)
						fr.Bytes = uint64((b % 16) + 1)
						fr.MaxLSN = uint64(b*100 + int(f))
						sets = append(sets, newRIDFixtureSet(t, file, digest, f, fr))
						wantRIDs[f] = append(wantRIDs[f], rids...)
						if fr.Bytes > wantBytes[f] {
							wantBytes[f] = fr.Bytes
						}
						if fr.MaxLSN > wantLSN[f] {
							wantLSN[f] = fr.MaxLSN
						}
					}
				}
				return sets, wantRIDs, wantBytes, wantLSN
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sets, wantRIDs, wantBytes, wantLSN := tc.buildSets()
			defer func() {
				for _, s := range sets {
					s.Release()
				}
			}()

			view, err := UnionStableResourceSets(sets...)
			if err != nil {
				t.Fatalf("UnionStableResourceSets: %v", err)
			}
			if got := view.Len(); got != tc.numFiles {
				t.Fatalf("view.Len()=%d want %d", got, tc.numFiles)
			}
			for f := uint64(1); f <= uint64(tc.numFiles); f++ {
				var objectID [16]byte
				binary.LittleEndian.PutUint64(objectID[:], f)
				identity := StableIdentity{Platform: "rid-union-test", ObjectID: objectID, Generation: 1}
				got := view.FrontierFor(identity, 1)
				if err := validateDurableFrontier(got); err != nil {
					t.Fatalf("file %d: validateDurableFrontier: %v", f, err)
				}
				if got.Bytes != wantBytes[f] || got.MaxLSN != wantLSN[f] {
					t.Fatalf("file %d: scalar frontier=(%d,%d) want (%d,%d)", f, got.Bytes, got.MaxLSN, wantBytes[f], wantLSN[f])
				}
				want := NewRIDFrontier(wantRIDs[f])
				if got.RIDCount != want.RIDCount || got.RIDMin != want.RIDMin || got.RIDMax != want.RIDMax ||
					got.MaxRID != want.MaxRID || got.RIDSetDigest != want.RIDSetDigest {
					t.Fatalf("file %d: frontier summary=%+v want %+v", f, got, want)
				}
				if !slices.Equal(got.RIDs(), want.RIDs()) {
					t.Fatalf("file %d: RIDs mismatch (got len %d, want len %d)", f, len(got.RIDs()), len(want.RIDs()))
				}
			}

			// Verify physical-only union mode produces the same exact frontiers.
			physView, err := unionStableResourceSets(stableResourceViewPhysicalPinned, sets...)
			if err != nil {
				t.Fatalf("unionStableResourceSets(physical): %v", err)
			}
			if physView.Len() != tc.numFiles {
				t.Fatalf("physView.Len()=%d want %d", physView.Len(), tc.numFiles)
			}
			for f := uint64(1); f <= uint64(tc.numFiles); f++ {
				var objectID [16]byte
				binary.LittleEndian.PutUint64(objectID[:], f)
				identity := StableIdentity{Platform: "rid-union-test", ObjectID: objectID, Generation: 1}
				got := physView.FrontierFor(identity, 1)
				want := NewRIDFrontier(wantRIDs[f])
				if got.RIDSetDigest != want.RIDSetDigest || got.RIDCount != want.RIDCount {
					t.Fatalf("file %d (physical): frontier=%+v want %+v", f, got, want)
				}
			}
		})
	}
}

func TestUnionStableResourceSetsRejectsCorruptFrontier(t *testing.T) {
	file := writeStableResourceFixture(t, t.TempDir(), "corrupt-rid.vlog", "0123456789abcdef")
	digest := sha256.Sum256([]byte("corrupt-rid-header"))

	corruptEntry := func(set *StableResourceSet, mutate func(*DurableFrontier)) {
		set.mu.Lock()
		defer set.mu.Unlock()
		if len(set.entries) > 0 {
			mutate(&set.entries[0].frontier)
			return
		}
		set.rangeEntriesLocked(func(e *stableResourceEntry) bool {
			mutate(&e.frontier)
			return false
		})
	}

	for _, indexed := range []bool{false, true} {
		prefix := "linear"
		if indexed {
			prefix = "indexed"
		}
		t.Run(prefix, func(t *testing.T) {
			makeBaseSets := func(count int) []*StableResourceSet {
				var sets []*StableResourceSet
				if indexed {
					// Add 20 distinct physical files first to force indexed lookup.
					for f := uint64(100); f < 120; f++ {
						sets = append(sets, newRIDFixtureSet(t, file, digest, f, NewRIDFrontier([]uint64{f})))
					}
				}
				for i := 0; i < count; i++ {
					fr := NewRIDFrontier([]uint64{uint64(i*10 + 1), uint64(i*10 + 2)})
					fr.Bytes = 4
					sets = append(sets, newRIDFixtureSet(t, file, digest, 1, fr))
				}
				return sets
			}
			releaseAll := func(sets []*StableResourceSet) {
				for _, s := range sets {
					s.Release()
				}
			}

			t.Run("corrupt-first-entry-digest", func(t *testing.T) {
				sets := makeBaseSets(3)
				defer releaseAll(sets)
				target := 0
				if indexed {
					target = 20
				}
				corruptEntry(sets[target], func(f *DurableFrontier) {
					f.RIDSetDigest[0] ^= 0xff
				})
				if _, err := UnionStableResourceSets(sets...); !errors.Is(err, ErrResourceConflict) {
					t.Fatalf("got err=%v want ErrResourceConflict", err)
				}
			})

			t.Run("corrupt-late-incoming-digest", func(t *testing.T) {
				sets := makeBaseSets(5)
				defer releaseAll(sets)
				corruptEntry(sets[len(sets)-1], func(f *DurableFrontier) {
					f.RIDSetDigest[31] ^= 0x01
				})
				if _, err := UnionStableResourceSets(sets...); !errors.Is(err, ErrResourceConflict) {
					t.Fatalf("got err=%v want ErrResourceConflict", err)
				}
			})

			t.Run("corrupt-late-incoming-unsorted", func(t *testing.T) {
				sets := makeBaseSets(5)
				defer releaseAll(sets)
				corruptEntry(sets[len(sets)-1], func(f *DurableFrontier) {
					f.exactRIDs = &exactRIDMembership{values: []uint64{99, 50}}
					*f = exactRIDSummary(f.exactRIDs.values)
					f.exactRIDs = &exactRIDMembership{values: []uint64{99, 50}}
				})
				if _, err := UnionStableResourceSets(sets...); !errors.Is(err, ErrResourceConflict) {
					t.Fatalf("got err=%v want ErrResourceConflict", err)
				}
			})

			t.Run("corrupt-late-incoming-missing-exact", func(t *testing.T) {
				sets := makeBaseSets(5)
				defer releaseAll(sets)
				corruptEntry(sets[len(sets)-1], func(f *DurableFrontier) {
					f.exactRIDs = nil
				})
				if _, err := UnionStableResourceSets(sets...); !errors.Is(err, ErrResourceConflict) {
					t.Fatalf("got err=%v want ErrResourceConflict", err)
				}
			})
		})
	}
}

func BenchmarkExactRIDSummary(b *testing.B) {
	for _, n := range []int{16, 64, 512, 4096} {
		b.Run(fmt.Sprintf("rids=%d", n), func(b *testing.B) {
			values := make([]uint64, n)
			for i := range values {
				values[i] = uint64(i*2 + 1)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink DurableFrontier
			for i := 0; i < b.N; i++ {
				sink = exactRIDSummary(values)
			}
			if sink.RIDCount != uint64(n) {
				b.Fatalf("count=%d", sink.RIDCount)
			}
		})
	}
}

func BenchmarkUnionStableResourceSetsRID(b *testing.B) {
	for _, cfg := range []struct {
		name       string
		numSets    int
		ridsPerSet int
		mode       string
	}{
		{name: "sets=256/rids=32/monotonic", numSets: 256, ridsPerSet: 32, mode: "monotonic"},
		{name: "sets=1024/rids=32/monotonic", numSets: 1024, ridsPerSet: 32, mode: "monotonic"},
		{name: "sets=256/rids=32/overlapping", numSets: 256, ridsPerSet: 32, mode: "overlapping"},
		{name: "sets=256/rids=32/identical", numSets: 256, ridsPerSet: 32, mode: "identical"},
	} {
		b.Run(cfg.name, func(b *testing.B) {
			file := writeStableResourceFixture(b, b.TempDir(), "bench.vlog", "0123456789abcdef")
			digest := sha256.Sum256([]byte("bench-header"))
			sets := make([]*StableResourceSet, cfg.numSets)
			for s := 0; s < cfg.numSets; s++ {
				rids := make([]uint64, cfg.ridsPerSet)
				switch cfg.mode {
				case "monotonic":
					base := uint64(s*cfg.ridsPerSet) + 1
					for j := range rids {
						rids[j] = base + uint64(j)
					}
				case "overlapping":
					base := uint64((cfg.numSets-1-s)*8) + 1
					for j := range rids {
						rids[j] = base + uint64(j)
					}
				case "identical":
					for j := range rids {
						rids[j] = uint64(j + 1)
					}
				}
				fr := NewRIDFrontier(rids)
				fr.Bytes = 8
				fr.MaxLSN = uint64(s + 1)
				sets[s] = newRIDFixtureSet(b, file, digest, 1, fr)
			}
			b.Cleanup(func() {
				for _, s := range sets {
					s.Release()
				}
			})
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				view, err := UnionStableResourceSets(sets...)
				if err != nil {
					b.Fatal(err)
				}
				if view.Len() != 1 {
					b.Fatalf("len=%d", view.Len())
				}
			}
		})
	}
}
