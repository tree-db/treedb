package memtable

import (
	"encoding/binary"
	"math/rand"
	"slices"
	"testing"

	"treedb.dev/internal/node"
)

func makeBenchSecondaryMutations(seed int64, count, keyLen, valLen int) []COWMutation {
	rng := rand.New(rand.NewSource(seed))
	keyArena := make([]byte, count*keyLen)
	keys := make([][]byte, count)
	for i := 0; i < count; i++ {
		k := keyArena[i*keyLen : (i+1)*keyLen : (i+1)*keyLen]
		binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
		if keyLen >= 16 {
			binary.BigEndian.PutUint64(k[8:16], rng.Uint64())
		}
		if keyLen >= 24 {
			binary.BigEndian.PutUint64(k[16:24], uint64(i))
		}
		if keyLen >= 32 {
			binary.BigEndian.PutUint64(k[24:32], uint64(seed)^uint64(i))
		}
		keys[i] = k
	}
	slices.SortFunc(keys, slices.Compare)
	// Ensure strict uniqueness
	for i := 1; i < count; i++ {
		if slices.Equal(keys[i-1], keys[i]) {
			keys[i][keyLen-1]++
		}
	}
	var valArena []byte
	if valLen > 0 {
		valArena = make([]byte, count*valLen)
		for i := range valArena {
			valArena[i] = byte(i*31 + 7)
		}
	}
	out := make([]COWMutation, count)
	for i := 0; i < count; i++ {
		var v []byte
		if valLen > 0 {
			v = valArena[i*valLen : (i+1)*valLen : (i+1)*valLen]
		}
		out[i] = COWMutation{
			Key:   keys[i],
			Value: v,
			Flags: node.FlagInline,
		}
	}
	return out
}

func makeBenchOverlappingRuns(numRuns, perRun, keyLen, commonPrefixLen int, disjoint bool) ([]cowBulkRun, *COWPrebuiltBulk, int) {
	rng := rand.New(rand.NewSource(991122))
	runs := make([]cowBulkRun, numRuns-1)
	total := 0
	var prebuilt *COWPrebuiltBulk
	prefix := make([]byte, commonPrefixLen)
	for i := range prefix {
		prefix[i] = byte('a' + (i % 26))
	}
	for r := 0; r < numRuns; r++ {
		keyArena := make([]byte, perRun*keyLen)
		keys := make([]string, perRun)
		for i := 0; i < perRun; i++ {
			k := keyArena[i*keyLen : (i+1)*keyLen]
			if commonPrefixLen > 0 {
				copy(k[:commonPrefixLen], prefix)
			}
			off := commonPrefixLen
			if disjoint {
				binary.BigEndian.PutUint32(k[off:off+4], uint32(r))
				binary.BigEndian.PutUint64(k[off+4:off+12], uint64(i))
			} else {
				for off+8 <= keyLen {
					binary.BigEndian.PutUint64(k[off:off+8], rng.Uint64())
					off += 8
				}
				for off < keyLen {
					k[off] = byte(rng.Intn(256))
					off++
				}
			}
			keys[i] = string(k)
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
		ents := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			ents[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		total += len(ents)
		if r < numRuns-1 {
			runs[r] = cowBulkRun{
				minKey:  ents[0].key,
				maxKey:  ents[len(ents)-1].key,
				entries: ents,
			}
		} else {
			prebuilt = &COWPrebuiltBulk{
				entries: ents,
				minKey:  ents[0].key,
				maxKey:  ents[len(ents)-1].key,
			}
		}
	}
	return runs, prebuilt, total
}

func BenchmarkBuildCOWPrebuiltBulk(b *testing.B) {
	b.Run("SecondaryIdx16_2500Docs", func(b *testing.B) {
		const idxCount = 16
		const docs = 2500
		batches := make([][]COWMutation, idxCount)
		charges := make([]uint64, idxCount)
		for i := 0; i < idxCount; i++ {
			batches[i] = makeBenchSecondaryMutations(int64(100+i), docs, 32, 0)
			pc, _, ok := MeasureCOWPrebuiltBulk(batches[i])
			if !ok {
				b.Fatalf("MeasureCOWPrebuiltBulk[%d] failed", i)
			}
			charges[i] = pc
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := 0; j < idxCount; j++ {
				pb := BuildCOWPrebuiltBulk(batches[j], charges[j])
				if pb == nil {
					b.Fatal("nil prebuilt")
				}
			}
		}
	})

	b.Run("SecondaryIdx32_2500Docs", func(b *testing.B) {
		const idxCount = 32
		const docs = 2500
		batches := make([][]COWMutation, idxCount)
		charges := make([]uint64, idxCount)
		for i := 0; i < idxCount; i++ {
			batches[i] = makeBenchSecondaryMutations(int64(200+i), docs, 32, 0)
			pc, _, ok := MeasureCOWPrebuiltBulk(batches[i])
			if !ok {
				b.Fatalf("MeasureCOWPrebuiltBulk[%d] failed", i)
			}
			charges[i] = pc
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for j := 0; j < idxCount; j++ {
				pb := BuildCOWPrebuiltBulk(batches[j], charges[j])
				if pb == nil {
					b.Fatal("nil prebuilt")
				}
			}
		}
	})

	b.Run("Primary_2500Docs_256BVal", func(b *testing.B) {
		batch := makeBenchSecondaryMutations(300, 2500, 24, 256)
		pc, _, ok := MeasureCOWPrebuiltBulk(batch)
		if !ok {
			b.Fatal("MeasureCOWPrebuiltBulk failed")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pb := BuildCOWPrebuiltBulk(batch, pc)
			if pb == nil {
				b.Fatal("nil prebuilt")
			}
		}
	})
}

func BenchmarkCowBulkMergePrebuiltDisjoint(b *testing.B) {
	cases := []struct {
		name            string
		numRuns         int
		perRun          int
		keyLen          int
		commonPrefixLen int
		disjoint        bool
	}{
		{"Overlapping8Runs_2500Each", 8, 2500, 32, 0, false},
		{"Overlapping8Runs_20000Each", 8, 20000, 32, 0, false},
		{"Overlapping8Runs_Prefix12B_20000Each", 8, 20000, 32, 12, false},
		{"Overlapping8Runs_Prefix4B_20000Each", 8, 20000, 32, 4, false},
		{"Overlapping4Runs_20000Each", 4, 20000, 32, 0, false},
		{"Disjoint8Runs_20000Each", 8, 20000, 32, 0, true},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			tail, pb, total := makeBenchOverlappingRuns(tc.numRuns, tc.perRun, tc.keyLen, tc.commonPrefixLen, tc.disjoint)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out := cowBulkMergePrebuiltDisjoint(tail, pb, total)
				if len(out) == 0 {
					b.Fatal("empty merge")
				}
			}
		})
	}

	b.Run("PartiallyOverlapping8Runs_20000Each", func(b *testing.B) {
		tail, pb, total := w7MergeMakePartiallyOverlappingRuns(8, 20000, 32)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := cowBulkMergePrebuiltDisjoint(tail, pb, total)
			if len(out) == 0 {
				b.Fatal("empty merge")
			}
		}
	})

	b.Run("SharedPrefixTie8Runs_20000Each", func(b *testing.B) {
		tail, pb, total := w7MergeMakeSharedPrefixTieRuns(8, 20000, 32)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := cowBulkMergePrebuiltDisjoint(tail, pb, total)
			if len(out) == 0 {
				b.Fatal("empty merge")
			}
		}
	})

	b.Run("Overlapping2Runs_20000Each", func(b *testing.B) {
		tail, pb, total := makeBenchOverlappingRuns(2, 20000, 32, 0, false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := cowBulkMergePrebuiltDisjoint(tail, pb, total)
			if len(out) == 0 {
				b.Fatal("empty merge")
			}
		}
	})
}

func w7MergeMakePartiallyOverlappingRuns(numRuns, perRun, keyLen int) ([]cowBulkRun, *COWPrebuiltBulk, int) {
	rng := rand.New(rand.NewSource(771122))
	runs := make([]cowBulkRun, numRuns-1)
	total := 0
	var prebuilt *COWPrebuiltBulk
	// Staggered concurrent-producer windows: run 0..numRuns-1 each span a
	// 2.5*perRun ID window shifted by perRun, giving disjoint head/tail regions
	// plus realistic multi-producer overlap in the middle.
	for r := 0; r < numRuns; r++ {
		keyArena := make([]byte, perRun*keyLen)
		keys := make([]string, perRun)
		base := uint64(r * perRun * 2)
		span := uint64(perRun * 3)
		for i := 0; i < perRun; i++ {
			k := keyArena[i*keyLen : (i+1)*keyLen]
			copy(k[0:8], "doc-id--")
			binary.BigEndian.PutUint64(k[8:16], base+uint64(rng.Int63n(int64(span))))
			binary.BigEndian.PutUint64(k[16:24], uint64(r)<<32|uint64(i))
			binary.BigEndian.PutUint64(k[24:32], rng.Uint64())
			keys[i] = string(k)
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
		ents := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			ents[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		total += len(ents)
		if r < numRuns-1 {
			runs[r] = cowBulkRun{minKey: ents[0].key, maxKey: ents[len(ents)-1].key, entries: ents}
		} else {
			prebuilt = &COWPrebuiltBulk{entries: ents, minKey: ents[0].key, maxKey: ents[len(ents)-1].key}
		}
	}
	return runs, prebuilt, total
}

func w7MergeMakeSharedPrefixTieRuns(numRuns, perRun, keyLen int) ([]cowBulkRun, *COWPrebuiltBulk, int) {
	rng := rand.New(rand.NewSource(881122))
	runs := make([]cowBulkRun, numRuns-1)
	total := 0
	var prebuilt *COWPrebuiltBulk
	// Match secondary index keys (e.g. age_1): 4-byte shared index tag ("age1",
	// skipped via global LCP) + 8-byte low-cardinality bucket whose leading byte
	// varies across buckets (so skip stops at 4 and the compared 8-byte prefix
	// k[4:12] takes only 64 values, producing heavy exact 8-byte prefix ties that
	// exercise cowMergeTieLoserBeats) + 20-byte varying docID suffix.
	for r := 0; r < numRuns; r++ {
		keyArena := make([]byte, perRun*keyLen)
		keys := make([]string, perRun)
		for i := 0; i < perRun; i++ {
			k := keyArena[i*keyLen : (i+1)*keyLen]
			copy(k[0:4], "age1")
			bucket := uint64(rng.Intn(64))
			binary.BigEndian.PutUint64(k[4:12], (bucket<<56)|0x00a1b2c3d4e5f600|bucket)
			binary.BigEndian.PutUint64(k[12:20], rng.Uint64())
			binary.BigEndian.PutUint64(k[20:28], uint64(r)<<32|uint64(i))
			binary.BigEndian.PutUint32(k[28:32], uint32(i))
			keys[i] = string(k)
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
		ents := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			ents[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		total += len(ents)
		if r < numRuns-1 {
			runs[r] = cowBulkRun{minKey: ents[0].key, maxKey: ents[len(ents)-1].key, entries: ents}
		} else {
			prebuilt = &COWPrebuiltBulk{entries: ents, minKey: ents[0].key, maxKey: ents[len(ents)-1].key}
		}
	}
	return runs, prebuilt, total
}
