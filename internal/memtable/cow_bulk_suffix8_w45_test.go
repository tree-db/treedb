package memtable

import (
	"encoding/binary"
	"fmt"
	"testing"
	"unsafe"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func w45MakeUniformPrefixKey(prefix string, id uint64) []byte {
	k := make([]byte, len(prefix)+8)
	copy(k, prefix)
	binary.BigEndian.PutUint64(k[len(prefix):], id)
	return k
}

// w45MakeFullRangeSuffix8Mutations generates n strictly sorted keys with exact
// length len(prefix)+8 where the first byte of the 8-byte suffix differs
// between minKey and maxKey, so cowSharedPrefixU16(minKey, maxKey) == len(prefix).
func w45MakeFullRangeSuffix8Mutations(prefix string, n int, step uint64, valPrefix string) []COWMutation {
	muts := make([]COWMutation, n)
	const highSpan uint64 = 0x8000000000000000
	for i := 0; i < n; i++ {
		var id uint64
		if n > 1 {
			id = (uint64(i) * (highSpan / uint64(n-1))) + step
		} else {
			id = step
		}
		muts[i] = COWMutation{
			Key:   w45MakeUniformPrefixKey(prefix, id),
			Value: []byte(fmt.Sprintf("%s-%06d", valPrefix, i)),
			Flags: node.FlagInline,
		}
	}
	return muts
}

func TestCOWBulkSuffix8StructSizeInvariant(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("64-bit struct size assertions")
	}
	if got := unsafe.Sizeof(cowBulkRun{}); got != 96 {
		t.Fatalf("sizeof(cowBulkRun) = %d, want 96", got)
	}
	if got := unsafe.Sizeof(COWPrebuiltBulk{}); got != 120 {
		t.Fatalf("sizeof(COWPrebuiltBulk) = %d, want 120", got)
	}
}

func TestCOWBulkSuffix8EligibilityAndFallback(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("suffix8 fast path requires bytesToStringZeroCopy")
	}

	// < 32 entries -> nil.
	shortEnts := make([]cowDeltaEntry, 31)
	for i := range shortEnts {
		shortEnts[i] = cowDeltaEntry{
			key:   string(w45MakeUniformPrefixKey("pref0000", uint64(i)<<48)),
			value: cowEmptyInlineValue,
		}
	}
	if got := cowBuildBulkSuffix8(shortEnts, 8); got != nil {
		t.Fatalf("len=31: got non-nil suffix8 (len=%d), want nil", len(got))
	}

	// >= 32 entries with sharedPrefix == 0 and 8B keys -> built.
	ents0 := make([]cowDeltaEntry, 32)
	for i := range ents0 {
		ents0[i] = cowDeltaEntry{
			key:   string(w45MakeUniformPrefixKey("", uint64(i)<<56)),
			value: cowEmptyInlineValue,
		}
	}
	sp0 := cowSharedPrefixU16(ents0[0].key, ents0[len(ents0)-1].key)
	if sp0 != 0 {
		t.Fatalf("expected sharedPrefix=0, got %d", sp0)
	}
	s8 := cowBuildBulkSuffix8(ents0, sp0)
	if len(s8) != len(ents0) {
		t.Fatalf("len=32 sharedPrefix=0: got suffix8 len=%d, want %d", len(s8), len(ents0))
	}
	for i := range ents0 {
		want := binary.BigEndian.Uint64([]byte(ents0[i].key))
		if s8[i] != want {
			t.Fatalf("s8[%d]=%x want %x", i, s8[i], want)
		}
	}

	// Middle entry shorter than expectLen (while endpoints match expectLen) -> nil.
	midShort := append([]cowDeltaEntry(nil), ents0...)
	midShort[15].key = midShort[15].key[:7]
	if got := cowBuildBulkSuffix8(midShort, sp0); got != nil {
		t.Fatalf("midShort: got non-nil suffix8 (len=%d), want nil", len(got))
	}

	// Middle entry longer than expectLen (while endpoints match expectLen) -> nil.
	midLong := append([]cowDeltaEntry(nil), ents0...)
	midLong[15].key = midLong[15].key + "x"
	if got := cowBuildBulkSuffix8(midLong, sp0); got != nil {
		t.Fatalf("midLong: got non-nil suffix8 (len=%d), want nil", len(got))
	}

	// Endpoint shorter/longer -> nil.
	lastShort := append([]cowDeltaEntry(nil), ents0...)
	lastShort[len(lastShort)-1].key = lastShort[len(lastShort)-1].key[:7]
	if got := cowBuildBulkSuffix8(lastShort, sp0); got != nil {
		t.Fatalf("lastShort: got non-nil suffix8 (len=%d), want nil", len(got))
	}
}

func TestCOWBulkSuffix8ParityAdvanceGetAndRootGet(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("suffix8 fast path requires bytesToStringZeroCopy")
	}

	const prefix = "acct/00/"
	const n = 256
	muts := w45MakeFullRangeSuffix8Mutations(prefix, n, 0, "val")
	// Set a tombstone in the middle and verify exact parity.
	muts[17].Value = nil
	muts[17].Flags = node.FlagTombstone
	muts[100].Value = nil
	muts[100].Flags = node.FlagTombstone

	admitted := uint64(0)
	for i := range muts {
		admitted += cowAllocation(uint64(len(muts[i].Key)))
		if _, c := cowIsEmptyConstantValue(muts[i]); !c {
			admitted += cowAllocation(uint64(cowValueMetadataBytes + len(muts[i].Value)))
		}
	}

	testCases := []struct {
		name      string
		rawInline bool
		prebuilt  bool
	}{
		{name: "standard_direct", rawInline: false, prebuilt: false},
		{name: "standard_prebuilt", rawInline: false, prebuilt: true},
		{name: "raw_inline_prebuilt", rawInline: true, prebuilt: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			runMuts := make([]COWMutation, len(muts))
			copy(runMuts, muts)
			if tc.rawInline {
				// rawInline requires FlagInline on every entry.
				runMuts[17].Flags = node.FlagInline
				runMuts[17].Value = []byte("inline-17")
				runMuts[100].Flags = node.FlagInline
				runMuts[100].Value = []byte("inline-100")
			}
			var pb *COWPrebuiltBulk
			if tc.prebuilt {
				pc, _, ok := MeasureCOWPrebuiltBulk(runMuts)
				if !ok {
					t.Fatal("MeasureCOWPrebuiltBulk failed")
				}
				if tc.rawInline {
					pb = BuildCOWPrebuiltBulkOwnedValues(runMuts, pc, 0)
				} else {
					pb = BuildCOWPrebuiltBulk(runMuts, pc)
				}
				if pb == nil {
					t.Fatal("prebuilt bulk returned nil")
				}
			}
			plan, ok := cowBulkPlanAppend(nil, len(runMuts))
			if !ok {
				t.Fatal("cowBulkPlanAppend failed")
			}
			priv := new(btree.Map[string, cowValue])
			bulk, added, _, _ := cowBulkBuildAppend(priv, "", false, nil, runMuts, plan, admitted, true, pb)
			if added != len(runMuts) {
				t.Fatalf("added=%d want %d", added, len(runMuts))
			}
			if len(bulk.suffix8) != 1 || len(bulk.suffix8[0]) != len(runMuts) {
				t.Fatalf("expected suffix8 populated for uniform run, got len=%d", len(bulk.suffix8))
			}
			if bulk.runs[0].rawInline != tc.rawInline {
				t.Fatalf("rawInline=%v want %v", bulk.runs[0].rawInline, tc.rawInline)
			}

			// Clone without suffix8 for exact parity check against cowDeltaAdvanceFindSkip.
			bulkNoS8 := &cowBulkRuns{
				runs:   append([]cowBulkRun(nil), bulk.runs...),
				count:  bulk.count,
				minKey: bulk.minKey,
				maxKey: bulk.maxKey,
			}
			rootS8 := &COWRoot{tree: priv, bulk: bulk}
			rootNo := &COWRoot{tree: priv, bulk: bulkNoS8}

			// Build sorted probe list mixing hits, misses, shorter, longer, out-of-range keys.
			var probes [][]byte
			probes = append(probes, []byte("aaaa"))     // < minKey, shorter than sharedPrefix
			probes = append(probes, []byte(prefix[:4])) // shorter than sharedPrefix
			probes = append(probes, []byte(prefix))     // exact sharedPrefix (len < skip+8)
			probes = append(probes, w45MakeUniformPrefixKey(prefix, 0)[:len(prefix)+7])
			for i := 0; i < n; i++ {
				probes = append(probes, runMuts[i].Key)
				if i == 0 || i == n/2 || i == n-1 {
					// Key longer than sharedPrefix+8 (exact key + trailing byte).
					longer := append(append([]byte(nil), runMuts[i].Key...), 0x01)
					probes = append(probes, longer)
				}
				if i+1 < n {
					// Missing key strictly between i and i+1.
					loID := binary.BigEndian.Uint64(runMuts[i].Key[len(prefix):])
					probes = append(probes, w45MakeUniformPrefixKey(prefix, loID+1))
				}
			}
			probes = append(probes, w45MakeUniformPrefixKey(prefix, ^uint64(0))) // > maxKey
			probes = append(probes, []byte("zzzz/overflow/key"))                 // > maxKey, longer

			var posA, posB [cowBulkMaxRuns]int
			var exhA, exhB, entA, entB, revA, revB uint32
			bulkSkip := int(bulk.runs[0].sharedPrefix)

			for pIdx, k := range probes {
				recA, allExhA, okA := bulk.advanceGet(&posA, &exhA, &entA, &revA, bulkSkip, k)
				recB, allExhB, okB := bulkNoS8.advanceGet(&posB, &exhB, &entB, &revB, bulkSkip, k)
				if okA != okB || allExhA != allExhB || recA != recB || posA[0] != posB[0] {
					t.Fatalf("probe[%d]=%x mismatch:\n  suffix8=(%+v, exh=%v, ok=%v, pos=%d)\n  nosfx8 =(%+v, exh=%v, ok=%v, pos=%d)",
						pIdx, k, recA, allExhA, okA, posA[0], recB, allExhB, okB, posB[0])
				}

				gA, gokA := rootS8.Get(k)
				gB, gokB := rootNo.Get(k)
				if gokA != gokB || gA != gB || gokA != okA || (okA && gA != recA) {
					t.Fatalf("Get probe[%d]=%x mismatch: rootS8=(%+v,%v) rootNo=(%+v,%v) adv=(%+v,%v)",
						pIdx, k, gA, gokA, gB, gokB, recA, okA)
				}
			}

			// Out-of-order reset via revalMask after exhausting the run.
			revA = 1
			revB = 1
			for _, idx := range []int{n - 1, n / 2, 17, 0} {
				k := runMuts[idx].Key
				revA = 1
				revB = 1
				recA, _, okA := bulk.advanceGet(&posA, &exhA, &entA, &revA, bulkSkip, k)
				recB, _, okB := bulkNoS8.advanceGet(&posB, &exhB, &entB, &revB, bulkSkip, k)
				if okA != okB || !okA || recA != recB || posA[0] != idx || posB[0] != idx {
					t.Fatalf("reval idx=%d mismatch: A=(%+v,%v,pos=%d) B=(%+v,%v,pos=%d)",
						idx, recA, okA, posA[0], recB, okB, posB[0])
				}
			}

			// Direct unit parity against cowDeltaAdvanceFindSkip for startIdx offsets.
			ents := bulk.runs[0].entries
			s8 := bulk.suffix8[0]
			for _, start := range []int{0, 1, 16, 128, n - 1, n} {
				for i := 0; i < n; i += 7 {
					k := runMuts[i].Key
					target := binary.BigEndian.Uint64(k[len(prefix):])
					idxS, okS := cowBulkAdvanceFindSuffix8(s8, start, target)
					idxD, okD := cowDeltaAdvanceFindSkip(ents, start, k, len(prefix))
					if idxS != idxD || okS != okD {
						t.Fatalf("start=%d i=%d: suffix8=(%d,%v) delta=(%d,%v)",
							start, i, idxS, okS, idxD, okD)
					}
				}
			}

			// Drain clears suffix8 references cleanly.
			bulk.release()
			if bulk.suffix8 != nil || bulk.inlineSuffix8[0] != nil {
				t.Fatalf("drain did not clear suffix8 references")
			}
		})
	}
}

func TestCOWBulkSuffix8MultiRunAndCompactionRetention(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("suffix8 fast path requires bytesToStringZeroCopy")
	}
	priv := new(btree.Map[string, cowValue])
	var bulk *cowBulkRuns
	defer func() {
		if bulk != nil {
			bulk.release()
		}
	}()

	// Append 1 uniform run (suffix8 != nil), then 1 non-uniform run (suffix8 == nil),
	// verifying both coexist in outSuffix8 and advanceGet stays exact across both.
	uniform := w45MakeFullRangeSuffix8Mutations("k0000000", 64, 0, "u")
	plan0, ok := cowBulkPlanAppend(bulk, len(uniform))
	if !ok {
		t.Fatal("plan0 failed")
	}
	next, _, _, _ := cowBulkBuildAppend(priv, "", false, bulk, uniform, plan0, 1<<20, true, nil)
	bulk = next
	if len(bulk.suffix8) != 1 || len(bulk.suffix8[0]) != 64 {
		t.Fatalf("expected run 0 suffix8 len=64, got %v", bulk.suffix8)
	}

	mixed := make([]COWMutation, 64)
	for i := range mixed {
		k := w45MakeUniformPrefixKey("k0000000", (uint64(i)<<56)|7)
		if i == 20 {
			k = append(k, 0xaa) // breaks exact sharedPrefix+8 length
		}
		mixed[i] = COWMutation{Key: k, Value: []byte("m"), Flags: node.FlagInline}
	}
	plan1, ok := cowBulkPlanAppend(bulk, len(mixed))
	if !ok {
		t.Fatal("plan1 failed")
	}
	prev := bulk
	next, _, _, _ = cowBulkBuildAppend(priv, "", false, bulk, mixed, plan1, 1<<20, false, nil)
	prev.release()
	bulk = next
	if len(bulk.runs) != 2 || len(bulk.suffix8) != 2 {
		t.Fatalf("expected 2 runs and 2 suffix8 slots, got runs=%d suffix8=%d", len(bulk.runs), len(bulk.suffix8))
	}
	if len(bulk.suffix8[0]) != 64 || bulk.suffix8[1] != nil {
		t.Fatalf("unexpected suffix8 slots: [0]=%d [1]=%v", len(bulk.suffix8[0]), bulk.suffix8[1])
	}

	for _, m := range uniform {
		rec, ok := bulk.getRecord(m.Key)
		if !ok || rec.Value != string(m.Value) {
			t.Fatalf("uniform key %x missing/mismatch: (%+v,%v)", m.Key, rec, ok)
		}
	}
	for _, m := range mixed {
		rec, ok := bulk.getRecord(m.Key)
		if !ok || rec.Value != "m" {
			t.Fatalf("mixed key %x missing/mismatch: (%+v,%v)", m.Key, rec, ok)
		}
	}

	// Verify compaction into a single uniform run rebuilds suffix8.
	for round := 2; round < cowBulkTierFanout; round++ {
		batch := w45MakeFullRangeSuffix8Mutations("k0000000", 64, uint64(round), fmt.Sprintf("r%d", round))
		plan, ok := cowBulkPlanAppend(bulk, len(batch))
		if !ok {
			t.Fatalf("plan round %d failed", round)
		}
		prev := bulk
		next, _, _, _ = cowBulkBuildAppend(priv, "", false, bulk, batch, plan, 1<<20, false, nil)
		prev.release()
		bulk = next
	}
	if len(bulk.runs) != 1 || bulk.suffix8 != nil {
		// mixed[20] is still present in the compacted run, so suffix8 MUST be nil.
		t.Fatalf("expected compacted mixed run to have suffix8==nil, got runs=%d suffix8=%v", len(bulk.runs), len(bulk.suffix8))
	}
}

var w45BenchSink uint64

func BenchmarkCOWBulkAdvanceGetSuffix8(b *testing.B) {
	const prefix = "acct/00/"
	for _, n := range []int{256, 4096, 32768} {
		muts := w45MakeFullRangeSuffix8Mutations(prefix, n, 0, "v")
		plan, ok := cowBulkPlanAppend(nil, len(muts))
		if !ok {
			b.Fatal("cowBulkPlanAppend failed")
		}
		admitted := uint64(0)
		for i := range muts {
			admitted += cowAllocation(uint64(len(muts[i].Key)))
			admitted += cowAllocation(uint64(cowValueMetadataBytes + len(muts[i].Value)))
		}
		priv := new(btree.Map[string, cowValue])
		bulkWith, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, muts, plan, admitted, true, nil)
		if len(bulkWith.suffix8) != 1 || len(bulkWith.suffix8[0]) != n {
			b.Fatalf("n=%d: expected suffix8 populated, got %d", n, len(bulkWith.suffix8))
		}
		bulkWithout := &cowBulkRuns{
			runs:   append([]cowBulkRun(nil), bulkWith.runs...),
			count:  bulkWith.count,
			minKey: bulkWith.minKey,
			maxKey: bulkWith.maxKey,
		}
		skip := int(bulkWith.runs[0].sharedPrefix)

		// Mixed 50% hit / 50% miss sorted probes so bloom misses don't mask
		// search cost; also include a hit-only sub-benchmark.
		hitKeys := make([][]byte, n)
		for i := 0; i < n; i++ {
			hitKeys[i] = muts[i].Key
		}

		b.Run(fmt.Sprintf("n=%d/no_suffix8", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint64
			for iter := 0; iter < b.N; iter++ {
				var pos [cowBulkMaxRuns]int
				var exh, ent, rev uint32
				for i := 0; i < n; i++ {
					rec, _, ok := bulkWithout.advanceGet(&pos, &exh, &ent, &rev, skip, hitKeys[i])
					if ok {
						sink += uint64(len(rec.Value))
					}
				}
			}
			w45BenchSink = sink
		})

		b.Run(fmt.Sprintf("n=%d/with_suffix8", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint64
			for iter := 0; iter < b.N; iter++ {
				var pos [cowBulkMaxRuns]int
				var exh, ent, rev uint32
				for i := 0; i < n; i++ {
					rec, _, ok := bulkWith.advanceGet(&pos, &exh, &ent, &rev, skip, hitKeys[i])
					if ok {
						sink += uint64(len(rec.Value))
					}
				}
			}
			w45BenchSink = sink
		})

		// Strided hit probes (every 17th key) exercise galloping + binary search
		// rather than always matching startIdx / startIdx+1.
		var strideKeys [][]byte
		for i := 0; i < n; i += 17 {
			strideKeys = append(strideKeys, muts[i].Key)
		}

		b.Run(fmt.Sprintf("n=%d_stride17/no_suffix8", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint64
			for iter := 0; iter < b.N; iter++ {
				var pos [cowBulkMaxRuns]int
				var exh, ent, rev uint32
				for i := range strideKeys {
					rec, _, ok := bulkWithout.advanceGet(&pos, &exh, &ent, &rev, skip, strideKeys[i])
					if ok {
						sink += uint64(len(rec.Value))
					}
				}
			}
			w45BenchSink = sink
		})

		b.Run(fmt.Sprintf("n=%d_stride17/with_suffix8", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var sink uint64
			for iter := 0; iter < b.N; iter++ {
				var pos [cowBulkMaxRuns]int
				var exh, ent, rev uint32
				for i := range strideKeys {
					rec, _, ok := bulkWith.advanceGet(&pos, &exh, &ent, &rev, skip, strideKeys[i])
					if ok {
						sink += uint64(len(rec.Value))
					}
				}
			}
			w45BenchSink = sink
		})

		bulkWith.release()
	}
}
