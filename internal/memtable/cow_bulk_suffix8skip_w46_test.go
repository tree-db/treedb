package memtable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
	"unsafe"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func w46MakeDenseSeqMutations(prefix string, start, n int, valPrefix string) []COWMutation {
	muts := make([]COWMutation, n)
	for i := 0; i < n; i++ {
		id := uint64(start + i)
		k := make([]byte, len(prefix)+8)
		copy(k, prefix)
		binary.BigEndian.PutUint64(k[len(prefix):], id)
		muts[i] = COWMutation{
			Key:   k,
			Value: []byte(fmt.Sprintf("%s-%06d", valPrefix, i)),
			Flags: node.FlagInline,
		}
	}
	return muts
}

func TestCOWBulkSuffix8SkipStructSizeInvariant(t *testing.T) {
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

func TestCOWBulkSuffix8SkipEligibilityAndZeroAllocReject(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("suffix8 fast path requires bytesToStringZeroCopy")
	}

	// Dense sequential big-endian IDs: "acct/000/" (9B) + uint64(1..256) (8B) = 17B.
	// sharedPrefix is 9 + 6 = 15 > len(key)-8 (9), so skip must back up to 9.
	const prefix = "acct/000/"
	muts := w46MakeDenseSeqMutations(prefix, 1, 256, "v")
	ents := make([]cowDeltaEntry, len(muts))
	for i := range muts {
		ents[i] = cowDeltaEntry{key: string(muts[i].Key), value: cowEmptyInlineValue}
	}
	sp := cowSharedPrefixU16(ents[0].key, ents[len(ents)-1].key)
	if int(sp) <= len(ents[0].key)-8 {
		t.Fatalf("test precondition failed: sharedPrefix=%d not > len-8 (%d)", sp, len(ents[0].key)-8)
	}
	s8, sSkip := cowBuildBulkSuffix8WithSkip(ents, sp)
	wantSkip := uint16(len(ents[0].key) - 8)
	if len(s8) != len(ents) || sSkip != wantSkip {
		t.Fatalf("got len=%d skip=%d, want len=%d skip=%d", len(s8), sSkip, len(ents), wantSkip)
	}
	for i := range ents {
		want := binary.BigEndian.Uint64([]byte(ents[i].key)[sSkip:])
		if s8[i] != want {
			t.Fatalf("s8[%d]=%x want %x", i, s8[i], want)
		}
	}

	// Exact 8-byte dense sequential keys: sharedPrefix=6 > len-8 (0) -> skip=0.
	ents8 := make([]cowDeltaEntry, 64)
	for i := range ents8 {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(1+i))
		ents8[i] = cowDeltaEntry{key: string(buf[:]), value: cowEmptyInlineValue}
	}
	sp8 := cowSharedPrefixU16(ents8[0].key, ents8[len(ents8)-1].key)
	if sp8 <= 0 {
		t.Fatalf("expected sharedPrefix > 0 for dense 8B keys, got %d", sp8)
	}
	s8Exact, sSkipExact := cowBuildBulkSuffix8WithSkip(ents8, sp8)
	if len(s8Exact) != len(ents8) || sSkipExact != 0 {
		t.Fatalf("8B dense: got len=%d skip=%d, want len=%d skip=0", len(s8Exact), sSkipExact, len(ents8))
	}

	// < 8B keys -> (nil, 0).
	ents7 := make([]cowDeltaEntry, 64)
	for i := range ents7 {
		ents7[i] = cowDeltaEntry{key: fmt.Sprintf("k%06d", i), value: cowEmptyInlineValue}
	}
	if len(ents7[0].key) != 7 {
		t.Fatalf("expected 7B key, got %d", len(ents7[0].key))
	}
	if got, gotSkip := cowBuildBulkSuffix8WithSkip(ents7, cowSharedPrefixU16(ents7[0].key, ents7[len(ents7)-1].key)); got != nil || gotSkip != 0 {
		t.Fatalf("7B keys: got (len=%d, skip=%d), want (nil, 0)", len(got), gotSkip)
	}

	// Uniform keys longer than sharedPrefix+8 -> (nil, 0) with zero allocs.
	entsLongTail := make([]cowDeltaEntry, 64)
	for i := range entsLongTail {
		entsLongTail[i] = cowDeltaEntry{key: fmt.Sprintf("o/%05d/00/0000", i), value: cowEmptyInlineValue}
	}
	spLong := cowSharedPrefixU16(entsLongTail[0].key, entsLongTail[len(entsLongTail)-1].key)
	if len(entsLongTail[0].key) <= int(spLong)+8 {
		t.Fatalf("test precondition failed: len=%d not > sharedPrefix+8 (%d)", len(entsLongTail[0].key), int(spLong)+8)
	}
	if got, gotSkip := cowBuildBulkSuffix8WithSkip(entsLongTail, spLong); got != nil || gotSkip != 0 {
		t.Fatalf("len > sharedPrefix+8: got (len=%d, skip=%d), want (nil, 0)", len(got), gotSkip)
	}
	if !testRaceEnabled {
		allocs := testing.AllocsPerRun(50, func() {
			s, sk := cowBuildBulkSuffix8WithSkip(entsLongTail, spLong)
			if s != nil || sk != 0 {
				t.Fatalf("unexpected non-nil suffix8")
			}
		})
		if allocs != 0 {
			t.Fatalf("rejected len>sharedPrefix+8 run allocated %.2f times/op, want 0", allocs)
		}
	}

	// < 32 entries -> (nil, 0).
	if got, gotSkip := cowBuildBulkSuffix8WithSkip(ents[:31], sp); got != nil || gotSkip != 0 {
		t.Fatalf("len=31: got (len=%d, skip=%d), want (nil, 0)", len(got), gotSkip)
	}

	// Mixed lengths in middle and endpoints -> (nil, 0) with zero heap allocations.
	mixedMidShort := append([]cowDeltaEntry(nil), ents...)
	mixedMidShort[100].key = mixedMidShort[100].key[:len(mixedMidShort[100].key)-1]
	mixedMidLong := append([]cowDeltaEntry(nil), ents...)
	mixedMidLong[100].key = mixedMidLong[100].key + "z"
	mixedLastShort := append([]cowDeltaEntry(nil), ents...)
	mixedLastShort[len(mixedLastShort)-1].key = mixedLastShort[len(mixedLastShort)-1].key[:len(mixedLastShort[len(mixedLastShort)-1].key)-1]

	for _, tc := range []struct {
		name string
		data []cowDeltaEntry
	}{
		{name: "mid_short", data: mixedMidShort},
		{name: "mid_long", data: mixedMidLong},
		{name: "last_short", data: mixedLastShort},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, gotSkip := cowBuildBulkSuffix8WithSkip(tc.data, sp)
			if got != nil || gotSkip != 0 {
				t.Fatalf("got (len=%d, skip=%d), want (nil, 0)", len(got), gotSkip)
			}
			if !testRaceEnabled {
				allocs := testing.AllocsPerRun(50, func() {
					s, sk := cowBuildBulkSuffix8WithSkip(tc.data, sp)
					if s != nil || sk != 0 {
						t.Fatalf("unexpected non-nil suffix8")
					}
				})
				if allocs != 0 {
					t.Fatalf("rejected mixed-length run allocated %.2f times/op, want 0", allocs)
				}
			}
		})
	}
}

func TestCOWBulkSuffix8SkipParityDenseIDs(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("suffix8 fast path requires bytesToStringZeroCopy")
	}

	const prefix = "accounts/"
	const n = 256
	muts := w46MakeDenseSeqMutations(prefix, 1, n, "acct")
	muts[17].Value = nil
	muts[17].Flags = node.FlagTombstone
	muts[199].Value = nil
	muts[199].Flags = node.FlagTombstone

	admitted := uint64(0)
	for i := range muts {
		admitted += cowAllocation(uint64(len(muts[i].Key)))
		if _, c := cowIsEmptyConstantValue(muts[i]); !c {
			admitted += cowAllocation(uint64(cowValueMetadataBytes + len(muts[i].Value)))
		}
	}

	for _, tc := range []struct {
		name      string
		rawInline bool
		prebuilt  bool
	}{
		{name: "standard_direct", rawInline: false, prebuilt: false},
		{name: "standard_prebuilt", rawInline: false, prebuilt: true},
		{name: "raw_inline_prebuilt", rawInline: true, prebuilt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runMuts := make([]COWMutation, len(muts))
			copy(runMuts, muts)
			if tc.rawInline {
				runMuts[17].Flags = node.FlagInline
				runMuts[17].Value = []byte("inline-17")
				runMuts[199].Flags = node.FlagInline
				runMuts[199].Value = []byte("inline-199")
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
			bulk, added, _, actualCharge := cowBulkBuildAppend(priv, "", false, nil, runMuts, plan, admitted, true, pb)
			if added != len(runMuts) {
				t.Fatalf("added=%d want %d", added, len(runMuts))
			}
			if actualCharge != plan.nodeCharge {
				t.Fatalf("actualCharge=%d want plan.nodeCharge=%d", actualCharge, plan.nodeCharge)
			}
			wantSkip := uint16(len(prefix))
			if len(bulk.suffix8) != 1 || len(bulk.suffix8[0]) != len(runMuts) {
				t.Fatalf("expected suffix8 populated, got %v", bulk.suffix8)
			}
			if len(bulk.suffix8Skip) != 1 || bulk.suffix8Skip[0] != wantSkip {
				t.Fatalf("suffix8Skip=%v want [%d]", bulk.suffix8Skip, wantSkip)
			}
			if int(bulk.runs[0].sharedPrefix) <= int(wantSkip) {
				t.Fatalf("test precondition failed: sharedPrefix=%d not > suffix8Skip=%d",
					bulk.runs[0].sharedPrefix, wantSkip)
			}

			bulkNoS8 := &cowBulkRuns{
				runs:   append([]cowBulkRun(nil), bulk.runs...),
				count:  bulk.count,
				minKey: bulk.minKey,
				maxKey: bulk.maxKey,
			}
			rootS8 := &COWRoot{tree: priv, bulk: bulk}
			rootNo := &COWRoot{tree: priv, bulk: bulkNoS8}

			var probes [][]byte
			probes = append(probes, []byte("aaaa"))
			probes = append(probes, []byte(prefix[:4]))
			probes = append(probes, []byte(prefix))
			probes = append(probes, w46MakeDenseSeqMutations(prefix, 0, 1, "x")[0].Key) // < minKey, same len
			probes = append(probes, muts[0].Key[:len(muts[0].Key)-1])
			for i := 0; i < n; i++ {
				probes = append(probes, runMuts[i].Key)
				if i == 0 || i == n/2 || i == n-1 {
					probes = append(probes, append(append([]byte(nil), runMuts[i].Key...), 0x00))
				}
			}
			// Missing key strictly after maxKey, same length and longer.
			probes = append(probes, w46MakeDenseSeqMutations(prefix, n+1, 1, "x")[0].Key)
			probes = append(probes, []byte("zzzz/out-of-range"))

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

			// Out-of-order revalidation checks.
			for _, idx := range []int{n - 1, 199, 128, 17, 0} {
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

			bulk.release()
			if bulk.suffix8 != nil || bulk.inlineSuffix8[0] != nil || bulk.suffix8Skip != nil || bulk.inlineSuffix8Skip[0] != 0 {
				t.Fatalf("drain did not clear suffix8 and suffix8Skip references")
			}
		})
	}
}

func TestCOWBulkSuffix8SkipMultiRunAndLookupOlderPrev(t *testing.T) {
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

	// Run 0: dense 16B keys ("acct0000" + uint64(1..64)), sharedPrefix=15, sSkip=8.
	r0 := w46MakeDenseSeqMutations("acct0000", 1, 64, "r0")
	plan0, ok := cowBulkPlanAppend(bulk, len(r0))
	if !ok {
		t.Fatal("plan0 failed")
	}
	next, _, _, charge0 := cowBulkBuildAppend(priv, "", false, bulk, r0, plan0, 1<<20, true, nil)
	if charge0 != plan0.nodeCharge {
		t.Fatalf("run0 charge=%d want %d", charge0, plan0.nodeCharge)
	}
	bulk = next

	// Run 1: mixed length -> suffix8 == nil, suffix8Skip[1] == 0, table still charged for outRuns=2.
	r1 := w46MakeDenseSeqMutations("acct0000", 1, 64, "r1")
	r1[30].Key = append(r1[30].Key, 0x01)
	plan1, ok := cowBulkPlanAppend(bulk, len(r1))
	if !ok {
		t.Fatal("plan1 failed")
	}
	prev := bulk
	next, added1, _, charge1 := cowBulkBuildAppend(priv, "", false, bulk, r1, plan1, 1<<20, false, nil)
	prev.release()
	bulk = next
	if added1 != 1 {
		t.Fatalf("run1 added=%d want 1", added1)
	}
	wantCharge1 := plan1.nodeCharge - cowBulkSuffix8SliceCharge(len(r1))
	if charge1 != wantCharge1 {
		t.Fatalf("run1 charge=%d want %d (plan=%d slice=%d)",
			charge1, wantCharge1, plan1.nodeCharge, cowBulkSuffix8SliceCharge(len(r1)))
	}

	// Run 2: dense 10B keys ("id" + uint64(1..64)), sharedPrefix=9, sSkip=2.
	r2 := w46MakeDenseSeqMutations("id", 1, 64, "r2")
	plan2, ok := cowBulkPlanAppend(bulk, len(r2))
	if !ok {
		t.Fatal("plan2 failed")
	}
	prev = bulk
	next, added2, _, charge2 := cowBulkBuildAppend(priv, "", false, bulk, r2, plan2, 1<<20, false, nil)
	prev.release()
	bulk = next
	if added2 != 64 || charge2 != plan2.nodeCharge {
		t.Fatalf("run2 added=%d charge=%d want added=64 charge=%d", added2, charge2, plan2.nodeCharge)
	}

	if len(bulk.runs) != 3 || len(bulk.suffix8) != 3 || len(bulk.suffix8Skip) != 3 {
		t.Fatalf("expected 3 slots: runs=%d suffix8=%d suffix8Skip=%d",
			len(bulk.runs), len(bulk.suffix8), len(bulk.suffix8Skip))
	}
	if len(bulk.suffix8[0]) != 64 || bulk.suffix8Skip[0] != 8 ||
		bulk.suffix8[1] != nil || bulk.suffix8Skip[1] != 0 ||
		len(bulk.suffix8[2]) != 64 || bulk.suffix8Skip[2] != 2 {
		t.Fatalf("unexpected suffix8 slots: lens=[%d,%d,%d] skips=%v",
			len(bulk.suffix8[0]), len(bulk.suffix8[1]), len(bulk.suffix8[2]), bulk.suffix8Skip)
	}

	// Verify overlapping append using both serial and parallel lookupOlderPrev
	// hitting run 0 (sSkip=8) and run 2 (sSkip=2) produces identical added & delta.
	overlap := make([]COWMutation, 0, cowBulkParallelMinEntries)
	// Include first 64 keys matching run 0 (skip=8) and extra keys matching run 2 (skip=2)
	// plus misses to exercise all paths.
	for i := 0; i < 64; i++ {
		overlap = append(overlap, w46MakeDenseSeqMutations("acct0000", 1+i, 1, "ov0")[0])
	}
	for i := 0; i < 64; i++ {
		overlap = append(overlap, w46MakeDenseSeqMutations("id", 1+i, 1, "ov2")[0])
	}
	for len(overlap) < cowBulkParallelMinEntries {
		idx := len(overlap) + 1000
		overlap = append(overlap, w46MakeDenseSeqMutations("zz", idx, 1, "ovz")[0])
	}
	planOv, ok := cowBulkPlanAppend(bulk, len(overlap))
	if !ok {
		t.Fatal("planOv failed")
	}
	runInline := func(tasks, work int, fn func(int)) {
		for i := 0; i < tasks; i++ {
			fn(i)
		}
	}
	serBulk, serAdded, serDelta, serCharge := cowBulkBuildAppendParallel(
		priv, "", false, bulk, overlap, planOv, 1<<20, false, nil, nil,
	)
	parBulk, parAdded, parDelta, parCharge := cowBulkBuildAppendParallel(
		priv, "", false, bulk, overlap, planOv, 1<<20, false, nil, runInline,
	)
	defer serBulk.release()
	defer parBulk.release()
	if serAdded != parAdded || serDelta != parDelta || serCharge != parCharge {
		t.Fatalf("serial vs parallel mismatch: ser=(%d,%+v,%d) par=(%d,%+v,%d)",
			serAdded, serDelta, serCharge, parAdded, parDelta, parCharge)
	}
	// Verify every key in r0, r1, r2 resolves correctly via getRecord and advanceGet.
	for _, m := range r1 {
		rec, ok := bulk.getRecord(m.Key)
		if !ok || rec.Value != string(m.Value) {
			t.Fatalf("getRecord(%x)=(%+v,%v) want %q", m.Key, rec, ok, m.Value)
		}
	}
	for _, m := range r2 {
		rec, ok := bulk.getRecord(m.Key)
		if !ok || rec.Value != string(m.Value) {
			t.Fatalf("getRecord(%x)=(%+v,%v) want %q", m.Key, rec, ok, m.Value)
		}
	}

	// Verify legacy *cowBulkRuns literal (suffix8 set, suffix8Skip == nil) retains
	// sharedPrefix cleanly when copied into a multi-run successor.
	legacyRunMuts := w45MakeFullRangeSuffix8Mutations("leg/0000", 64, 0, "l")
	legPlan, ok := cowBulkPlanAppend(nil, len(legacyRunMuts))
	if !ok {
		t.Fatal("legPlan failed")
	}
	legBase, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, legacyRunMuts, legPlan, 1<<20, true, nil)
	legBase.suffix8Skip = nil
	legBase.inlineSuffix8Skip[0] = 0
	legNextPlan, ok := cowBulkPlanAppend(legBase, len(r2))
	if !ok {
		t.Fatal("legNextPlan failed")
	}
	legNext, _, _, _ := cowBulkBuildAppend(priv, "", false, legBase, r2, legNextPlan, 1<<20, true, nil)
	defer legBase.release()
	defer legNext.release()
	if legNext.suffix8Skip[0] != legBase.runs[0].sharedPrefix {
		t.Fatalf("legacy suffix8Skip[0]=%d want %d", legNext.suffix8Skip[0], legBase.runs[0].sharedPrefix)
	}
}

func TestCOWBulkSuffix8BudgetAccountingAndReconciliation(t *testing.T) {
	if !bytesToStringZeroCopy {
		t.Skip("suffix8 fast path requires bytesToStringZeroCopy")
	}

	b, w := cowPrebuiltBulkTestNewWriter(t)
	var root *COWRoot
	defer func() {
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
		ret := w.Close()
		ret.Drain()
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("seed/%06d", i)),
			Value: []byte("v"),
			Flags: node.FlagInline,
		}
	}
	p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare(seed): %v", err)
	}
	root = p0.Publish()

	// 1. Mixed-length batch (outRuns == 1) refunds full suffix8 slice charge.
	mixed := w46MakeDenseSeqMutations("mix/", 1, 128, "mv")
	mixed[64].Key = append(mixed[64].Key, 'x')
	estMixed, err := w.Estimate(mixed, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Estimate(mixed): %v", err)
	}
	beforeMixed := b.Stats()
	pMixed, err := w.Prepare(mixed, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare(mixed): %v", err)
	}
	wantMixedNodes := estMixed.Nodes - cowBulkSuffix8SliceCharge(len(mixed))
	if pMixed.Charge().Nodes != wantMixedNodes {
		t.Fatalf("mixed Nodes=%d want %d (est=%d s8=%d)",
			pMixed.Charge().Nodes, wantMixedNodes, estMixed.Nodes, cowBulkSuffix8SliceCharge(len(mixed)))
	}
	ret := pMixed.Cancel()
	ret.Drain()
	if after := b.Stats(); after.TotalBytes != beforeMixed.TotalBytes || after.ReservedBytes != beforeMixed.ReservedBytes {
		t.Fatalf("Cancel(mixed) leaked: before=%+v after=%+v", beforeMixed, after)
	}

	// 2. Keys < 8B (outRuns == 1) refunds full suffix8 slice charge.
	shortKeys := make([]COWMutation, 128)
	for i := range shortKeys {
		shortKeys[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("s%06d", i)), // 7B
			Value: []byte("sv"),
			Flags: node.FlagInline,
		}
	}
	estShort, err := w.Estimate(shortKeys, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Estimate(short): %v", err)
	}
	pShort, err := w.Prepare(shortKeys, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare(short): %v", err)
	}
	wantShortNodes := estShort.Nodes - cowBulkSuffix8SliceCharge(len(shortKeys))
	if pShort.Charge().Nodes != wantShortNodes {
		t.Fatalf("short Nodes=%d want %d (est=%d s8=%d)",
			pShort.Charge().Nodes, wantShortNodes, estShort.Nodes, cowBulkSuffix8SliceCharge(len(shortKeys)))
	}
	// Publish shortKeys (no suffix8), then prepare a second <8B batch (outRuns == 2,
	// hasSuffix8 == false) and verify the multi-run suffix8 table charge is refunded too.
	next := pShort.Publish()
	ret = root.Release()
	ret.Drain()
	root = next

	shortKeys2 := make([]COWMutation, 128)
	for i := range shortKeys2 {
		shortKeys2[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("t%06d", i)), // 7B
			Value: []byte("tv"),
			Flags: node.FlagInline,
		}
	}
	estShort2, err := w.Estimate(shortKeys2, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Estimate(short2): %v", err)
	}
	pShort2, err := w.Prepare(shortKeys2, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare(short2): %v", err)
	}
	wantShort2Nodes := estShort2.Nodes - cowBulkSuffix8Charge(2, len(shortKeys2))
	if pShort2.Charge().Nodes != wantShort2Nodes {
		t.Fatalf("short2 Nodes=%d want %d (est=%d s8Total=%d)",
			pShort2.Charge().Nodes, wantShort2Nodes, estShort2.Nodes, cowBulkSuffix8Charge(2, len(shortKeys2)))
	}
	ret = pShort2.Cancel()
	ret.Drain()

	// 3. Tight budget refusal (1B over exact generation headroom including suffix8)
	// and exact-fit success on dense sequential big-endian IDs.
	limits := DefaultCOWLimits()
	tb, tw := cowTestWriter(t, limits)
	defer func() {
		cowTestClose(tw)
		tb.Close()
		if got := tb.Stats(); got.TotalBytes != 0 {
			t.Fatalf("tight budget leaked: %+v", got)
		}
	}()
	trSeed := cowTestPublish(t, tw, seed)
	defer cowTestRelease(trSeed)

	dense := w46MakeDenseSeqMutations("acct/000/", 1, 128, "dv")
	denseEst, err := tw.Estimate(dense, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Estimate(dense): %v", err)
	}
	wantMin := cowBulkBloomCharge(len(dense)) + cowBulkSuffix8SliceCharge(len(dense))
	if denseEst.Nodes < wantMin {
		t.Fatalf("denseEst.Nodes=%d < bloom+suffix8=%d", denseEst.Nodes, wantMin)
	}
	headroom := limits.MaxGenerationBytes - tb.Stats().HistoryBytes
	if _, err := tw.Prepare(dense, COWPrepareOptions{
		KnownBrandNewKeys: true,
		ExtraBytes:        headroom - denseEst.History() + 1,
	}); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("expected ErrCOWCapacity when 1B over dense suffix8 charge, got %v", err)
	}
	pExact, err := tw.Prepare(dense, COWPrepareOptions{
		KnownBrandNewKeys: true,
		ExtraBytes:        headroom - denseEst.History(),
	})
	if err != nil {
		t.Fatalf("exact-headroom Prepare(dense) failed: %v", err)
	}
	rExact := pExact.Publish()
	if rExact.bulk == nil || len(rExact.bulk.suffix8) != 1 || len(rExact.bulk.suffix8Skip) != 1 || rExact.bulk.suffix8Skip[0] != 9 {
		cowTestRelease(rExact)
		t.Fatalf("expected dense suffix8 with skip=9, got %+v", rExact.bulk)
	}
	cowTestRelease(rExact)
}

func TestCOWBulkSuffix8NonMonotonicAllocationBoundary4096To4095(t *testing.T) {
	// Verify cowBulkSuffix8PlannedSliceCharge is monotonically non-decreasing
	// across the 32 KiB AllocationCharge step (4095*8=32760 -> 40960 vs
	// 4096*8=32768 -> 32768) and up through 4200.
	var prev uint64
	for n := 0; n <= 4200; n++ {
		planned := cowBulkSuffix8PlannedSliceCharge(n)
		actual := cowBulkSuffix8SliceCharge(n)
		if planned < actual {
			t.Fatalf("n=%d: planned=%d < actual=%d", n, planned, actual)
		}
		if planned < prev {
			t.Fatalf("n=%d: planned=%d decreased below prev=%d", n, planned, prev)
		}
		prev = planned
	}
	if bytesToStringZeroCopy {
		if got4096, got4095 := cowBulkSuffix8SliceCharge(4096), cowBulkSuffix8SliceCharge(4095); got4096 >= got4095 {
			t.Fatalf("expected non-monotonic cliff: actual(4096)=%d >= actual(4095)=%d", got4096, got4095)
		}
		if gotPlanned, gotActual := cowBulkSuffix8PlannedSliceCharge(4096), cowBulkSuffix8SliceCharge(4095); gotPlanned < gotActual {
			t.Fatalf("planned(4096)=%d < actual(4095)=%d", gotPlanned, gotActual)
		}
	}

	b, w := cowPrebuiltBulkTestNewWriter(t)
	var root *COWRoot
	defer func() {
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
		ret := w.Close()
		ret.Drain()
		b.Close()
		if got := b.Stats(); got.TotalBytes != 0 {
			t.Fatalf("leaked budget stats: %+v", got)
		}
	}()

	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("seed/%06d", i)),
			Value: []byte("v"),
			Flags: node.FlagInline,
		}
	}
	p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
	if err != nil {
		t.Fatalf("Prepare(seed): %v", err)
	}
	root = p0.Publish()

	// Append 8 batches of 512 8-byte big-endian keys; batch 7 duplicates the last
	// key of batch 6 so mergeMaxLen=4096 compacts to exactly 4095 distinct keys.
	const batchN = 512
	for batchIdx := 0; batchIdx < cowBulkTierFanout; batchIdx++ {
		start := batchIdx * batchN
		if batchIdx == cowBulkTierFanout-1 {
			start-- // overlap 1 key with batch 6 -> 4095 distinct keys
		}
		batch := w46MakeDenseSeqMutations("", start, batchN, fmt.Sprintf("b%d", batchIdx))
		if len(batch[0].Key) != 8 {
			t.Fatalf("expected 8B key, got %d", len(batch[0].Key))
		}
		est, err := w.Estimate(batch, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("batch %d Estimate: %v", batchIdx, err)
		}
		before := b.Stats()
		if batchIdx == cowBulkTierFanout-1 {
			pCancel, err := w.Prepare(batch, COWPrepareOptions{})
			if err != nil {
				t.Fatalf("batch %d Prepare(cancel) failed (ErrCOWCapacity regression?): %v", batchIdx, err)
			}
			maxBloom := cowBulkBloomCharge(cowBulkTierFanout * batchN)
			actualBloom := cowBulkBloomCharge(cowBulkTierFanout*batchN - 1)
			plannedS8 := cowBulkSuffix8PlannedSliceCharge(cowBulkTierFanout * batchN)
			actualS8 := cowBulkSuffix8SliceCharge(cowBulkTierFanout*batchN - 1)
			wantNodes := est.Nodes - (maxBloom - actualBloom) - (plannedS8 - actualS8)
			if pCancel.Charge().Nodes != wantNodes {
				ret := pCancel.Cancel()
				ret.Drain()
				t.Fatalf("cancelled Nodes=%d want %d (est=%d maxBloom=%d actualBloom=%d plannedS8=%d actualS8=%d)",
					pCancel.Charge().Nodes, wantNodes, est.Nodes, maxBloom, actualBloom, plannedS8, actualS8)
			}
			ret := pCancel.Cancel()
			ret.Drain()
			if after := b.Stats(); after.TotalBytes != before.TotalBytes || after.ReservedBytes != before.ReservedBytes {
				t.Fatalf("Cancel leaked stats: before=%+v after=%+v", before, after)
			}
		}
		p, err := w.Prepare(batch, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("batch %d Prepare failed: %v", batchIdx, err)
		}
		if batchIdx == cowBulkTierFanout-1 {
			maxBloom := cowBulkBloomCharge(cowBulkTierFanout * batchN)
			actualBloom := cowBulkBloomCharge(cowBulkTierFanout*batchN - 1)
			plannedS8 := cowBulkSuffix8PlannedSliceCharge(cowBulkTierFanout * batchN)
			actualS8 := cowBulkSuffix8SliceCharge(cowBulkTierFanout*batchN - 1)
			wantNodes := est.Nodes - (maxBloom - actualBloom) - (plannedS8 - actualS8)
			if p.Charge().Nodes != wantNodes {
				ret := p.Cancel()
				ret.Drain()
				t.Fatalf("compacted Nodes=%d want %d (est=%d maxBloom=%d actualBloom=%d plannedS8=%d actualS8=%d)",
					p.Charge().Nodes, wantNodes, est.Nodes, maxBloom, actualBloom, plannedS8, actualS8)
			}
		}
		next := p.Publish()
		ret := root.Release()
		ret.Drain()
		root = next
	}
	if root.bulk == nil || len(root.bulk.runs) != 1 || len(root.bulk.runs[0].entries) != 4095 {
		t.Fatalf("expected 1 compacted run of 4095 entries, got %+v", root.bulk)
	}
	if bytesToStringZeroCopy {
		if len(root.bulk.suffix8) != 1 || len(root.bulk.suffix8[0]) != 4095 || root.bulk.suffix8Skip[0] != 0 {
			t.Fatalf("expected suffix8 len=4095 skip=0, got suffix8=%d skip=%v", len(root.bulk.suffix8), root.bulk.suffix8Skip)
		}
	} else if root.bulk.suffix8 != nil {
		t.Fatalf("treedb_safe: expected nil suffix8, got len=%d", len(root.bulk.suffix8))
	}
}

func BenchmarkCOWBulkAdvanceGetSuffix8Dense(b *testing.B) {
	const prefix = "accounts/"
	for _, n := range []int{256, 4096, 32768} {
		muts := w46MakeDenseSeqMutations(prefix, 1, n, "v")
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
		if skip <= len(prefix) {
			b.Fatalf("n=%d: expected sharedPrefix (%d) > len(prefix) (%d)", n, skip, len(prefix))
		}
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
