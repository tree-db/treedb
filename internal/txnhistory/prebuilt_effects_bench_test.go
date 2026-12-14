package txnhistory

import (
	"encoding/binary"
	"math/rand"
	"slices"
	"testing"
)

func makeBenchNativeEffects(nsCount, perNS int, unsortedNS bool) []Effect {
	rng := rand.New(rand.NewSource(20261214))
	total := nsCount * perNS
	effects := make([]Effect, total)
	off := 0
	for n := 0; n < nsCount; n++ {
		domain := uint64(n + 1)
		if unsortedNS && n == nsCount-1 {
			domain = 0
		}
		ns := Namespace{
			Kind:           CollectionNamespace,
			Collection:     7,
			Domain:         domain,
			Interpretation: 1,
		}
		// Match collections planner: keys allocated in a per-index arena in doc
		// order, then sorted by key so consecutive Effect.Key slices point to
		// non-contiguous offsets within the index arena.
		const keyLen = 32
		arena := make([]byte, perNS*keyLen)
		keys := make([][]byte, perNS)
		for i := 0; i < perNS; i++ {
			k := arena[i*keyLen : (i+1)*keyLen : (i+1)*keyLen]
			binary.BigEndian.PutUint32(k[0:4], uint32(n+1))
			binary.BigEndian.PutUint64(k[4:12], rng.Uint64())
			binary.BigEndian.PutUint64(k[12:20], rng.Uint64())
			binary.BigEndian.PutUint64(k[20:28], uint64(i))
			binary.BigEndian.PutUint32(k[28:32], uint32(i))
			keys[i] = k
		}
		slices.SortFunc(keys, func(a, b []byte) int {
			return slices.Compare(a, b)
		})
		for i := 0; i < perNS; i++ {
			effects[off] = Effect{
				Namespace: ns,
				Kind:      PointEffect,
				Key:       keys[i],
			}
			off++
		}
	}
	return effects
}

func BenchmarkBuildPrebuiltEffects(b *testing.B) {
	cases := []struct {
		name       string
		nsCount    int
		perNS      int
		unsortedNS bool
		withMeas   bool
	}{
		{"Idx16_2500Docs_Sorted", 17, 2500, false, false},
		{"Idx16_2500Docs_MeasureAndBuild", 17, 2500, false, true},
		{"Idx32_1800Docs_Sorted", 33, 1800, false, false},
		{"Idx32_2500Docs_Sorted", 33, 2500, false, false},
		{"Idx16_2500Docs_UnsortedNS", 17, 2500, true, false},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			raw := makeBenchNativeEffects(tc.nsCount, tc.perNS, tc.unsortedNS)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if tc.withMeas {
					if _, ok := MeasurePrebuiltEffects(raw); !ok {
						b.Fatal("MeasurePrebuiltEffects failed")
					}
				}
				pb, err := BuildPrebuiltEffects(raw)
				if err != nil || pb == nil {
					b.Fatalf("BuildPrebuiltEffects: %v", err)
				}
				pb.Release()
			}
		})
	}
}
