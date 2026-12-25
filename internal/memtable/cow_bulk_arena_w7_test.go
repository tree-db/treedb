package memtable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"testing"

	"treedb.dev/engine/page"
	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

var w7_1382_sink *cowBulkRuns

func w7_1382_make16BKeyBatch(n, valLen int, base uint64) []COWMutation {
	out := make([]COWMutation, n)
	keyBuf := make([]byte, n*16)
	var valBuf []byte
	if valLen > 0 {
		valBuf = make([]byte, n*valLen)
	}
	for i := 0; i < n; i++ {
		k := keyBuf[i*16 : (i+1)*16]
		copy(k[0:8], "acct/pk/")
		binary.BigEndian.PutUint64(k[8:16], base+uint64(i))
		var v []byte
		if valLen > 0 {
			v = valBuf[i*valLen : (i+1)*valLen]
			binary.LittleEndian.PutUint64(v[0:8], base+uint64(i))
			for j := 8; j < valLen; j++ {
				v[j] = byte((i + j) & 0xff)
			}
		}
		out[i] = COWMutation{
			Key:   k,
			Value: v,
			Flags: node.FlagInline,
		}
	}
	return out
}

func w7_1382_cloneMutations(src []COWMutation) []COWMutation {
	out := make([]COWMutation, len(src))
	for i, m := range src {
		out[i] = COWMutation{
			Key:      bytes.Clone(m.Key),
			Value:    bytes.Clone(m.Value),
			Ptr:      m.Ptr,
			Revision: m.Revision,
			Flags:    m.Flags,
		}
	}
	return out
}

func w7_1382_mutateInputInPlace(muts []COWMutation) {
	for i := range muts {
		for j := range muts[i].Key {
			muts[i].Key[j] ^= 0xff
		}
		for j := range muts[i].Value {
			muts[i].Value[j] ^= 0xaa
		}
	}
}

func w7_1382_verifyEntries(t *testing.T, label string, entries []cowDeltaEntry, want []COWMutation) {
	t.Helper()
	if len(entries) != len(want) {
		t.Fatalf("%s: len=%d want %d", label, len(entries), len(want))
	}
	for i, w := range want {
		de := entries[i]
		if de.key != string(w.Key) {
			t.Fatalf("%s: key[%d]=%x want %x", label, i, de.key, w.Key)
		}
		rec := de.value.record(de.key)
		if rec.Flags != w.Flags || rec.Ptr != w.Ptr || rec.Revision != w.Revision || rec.Value != string(w.Value) {
			t.Fatalf("%s: rec[%d]=(val=%x flags=%d ptr=%+v rev=%d) want (val=%x flags=%d ptr=%+v rev=%d)",
				label, i, rec.Value, rec.Flags, rec.Ptr, rec.Revision, w.Value, w.Flags, w.Ptr, w.Revision)
		}
	}
}

func w7_1382_admittedPayload(entries []COWMutation) uint64 {
	var perKeyAdmitted, perValAdmitted, totalKeyBytes, totalValBytes uint64
	for _, e := range entries {
		kLen := uint64(len(e.Key))
		totalKeyBytes += kLen
		perKeyAdmitted += cowAllocation(kLen)
		if _, isConst := cowIsEmptyConstantValue(e); !isConst {
			vLen := uint64(cowValueMetadataBytes + len(e.Value))
			totalValBytes += vLen
			perValAdmitted += cowAllocation(vLen)
		}
	}
	keyPayload := perKeyAdmitted
	valPayload := perValAdmitted
	if bytesToStringZeroCopy {
		if totalValBytes > 0 {
			if vc := cowAllocation(totalValBytes); vc < valPayload {
				valPayload = vc
			}
		}
		if totalKeyBytes > 0 {
			if kc := cowAllocation(totalKeyBytes); kc < keyPayload {
				keyPayload = kc
			}
		}
	}
	return keyPayload + valPayload
}

func TestCOWBulkBuildAppendKeyArenaAllocsAndReadback_W7_1382(t *testing.T) {
	ns := []int{2500, 3000, 3500, 4095}
	valLens := []int{64, 50}

	for _, valLen := range valLens {
		for _, n := range ns {
			t.Run(fmt.Sprintf("N=%d/val=%dB", n, valLen), func(t *testing.T) {
				muts := w7_1382_make16BKeyBatch(n, valLen, 1_000_000)
				want := w7_1382_cloneMutations(muts)
				admitted := w7_1382_admittedPayload(muts)
				plan, ok := cowBulkPlanAppend(nil, len(muts))
				if !ok {
					t.Fatalf("cowBulkPlanAppend failed")
				}
				priv := new(btree.Map[string, cowValue])

				// Verify allocation count on cowBulkBuildAppend (prebuilt == nil).
				if !testRaceEnabled && bytesToStringZeroCopy && strconv.IntSize == 64 {
					allocs := testing.AllocsPerRun(10, func() {
						next, added, _, _ := cowBulkBuildAppend(
							priv, "", false, nil, muts, plan, admitted, true, nil,
						)
						if added != n || next == nil || next.count != n {
							t.Fatalf("unexpected result: added=%d next=%v", added, next)
						}
						w7_1382_sink = next
					})
					t.Logf("N=%d val=%dB: cowBulkBuildAppend allocs=%.1f", n, valLen, allocs)
					if allocs > 16 {
						t.Fatalf("N=%d val=%dB: cowBulkBuildAppend allocs=%.1f, want <= 16", n, valLen, allocs)
					}
				}

				// Verify end-to-end COWWriter Prepare/Publish/Get/Scan/Release + budget release.
				limits := DefaultCOWLimits()
				limits.MaxGenerationBytes = 64 << 20
				limits.MaxInFlightBytes = 64 << 20
				limits.MaxTotalBytes = 128 << 20
				limits.MaxRetiredBytes = 128 << 20
				budget, err := NewCOWBudget(limits)
				if err != nil {
					t.Fatalf("NewCOWBudget: %v", err)
				}
				writer, err := NewCOWWriter(budget)
				if err != nil {
					budget.Close()
					t.Fatalf("NewCOWWriter: %v", err)
				}

				seed := w7_1382_make16BKeyBatch(cowBulkMinTreeEntries, valLen, 0)
				pSeed, err := writer.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
				if err != nil {
					t.Fatalf("Prepare(seed): %v", err)
				}
				rSeed := pSeed.Publish()

				pBulk, err := writer.Prepare(muts, COWPrepareOptions{KnownBrandNewKeys: true})
				if err != nil {
					t.Fatalf("Prepare(bulk): %v", err)
				}
				rBulk := pBulk.Publish()
				if rBulk.bulk == nil || len(rBulk.bulk.runs) != 1 {
					t.Fatalf("expected bulk run layer, got %+v", rBulk.bulk)
				}

				// Mutate caller input buffers to prove zero aliasing.
				w7_1382_mutateInputInPlace(muts)
				w7_1382_verifyEntries(t, "bulk-run", rBulk.bulk.runs[0].entries, want)

				// Spot-check Get across start, middle, end.
				for _, idx := range []int{0, 1, n / 3, n / 2, n - 2, n - 1} {
					rec, found := rBulk.Get(want[idx].Key)
					if !found || rec.Value != string(want[idx].Value) {
						t.Fatalf("Get[%d] = (%+v, %v), want value len %d", idx, rec, found, len(want[idx].Value))
					}
				}

				retSeed := rSeed.Release()
				retSeed.Drain()
				retBulk := rBulk.Release()
				retBulk.Drain()
				retWriter := writer.Close()
				retWriter.Drain()
				if inFlight := budget.Stats(); inFlight.ReservedBytes != 0 || inFlight.HistoryBytes != 0 {
					t.Fatalf("in-flight/history bytes non-zero after release: %+v", inFlight)
				}
				budget.Close()
				if stats := budget.Stats(); stats.ReservedBytes != 0 || stats.TotalBytes != 0 {
					t.Fatalf("budget leak after close: %+v", stats)
				}
			})
		}
	}
}

func TestCOWBulkBuildAppendExactSizeClassValuesAndCompactPath_W7_1382(t *testing.T) {
	// Verify valArena exact-size-class values (len=39 => vSize=64, len=103 => vSize=128)
	// and empty inline values also pack without per-entry heap fallback on both
	// non-compacting and compacting merge paths.
	cases := []struct {
		name      string
		n         int
		valLen    int
		maxAllocs float64
	}{
		{name: "exact_val64_N2500", n: 2500, valLen: 39, maxAllocs: 40},
		{name: "exact_val128_N2500", n: 2500, valLen: 103, maxAllocs: 40},
		{name: "empty_inline_N3500", n: 3500, valLen: 0, maxAllocs: 25},
		{name: "empty_inline_N4095", n: 4095, valLen: 0, maxAllocs: 30},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			muts := w7_1382_make16BKeyBatch(tc.n, tc.valLen, 2_000_000)
			want := w7_1382_cloneMutations(muts)
			admitted := w7_1382_admittedPayload(muts)
			plan, ok := cowBulkPlanAppend(nil, len(muts))
			if !ok {
				t.Fatal("cowBulkPlanAppend failed")
			}
			priv := new(btree.Map[string, cowValue])

			if !testRaceEnabled && bytesToStringZeroCopy && strconv.IntSize == 64 {
				allocs := testing.AllocsPerRun(5, func() {
					next, added, _, _ := cowBulkBuildAppend(
						priv, "", false, nil, muts, plan, admitted, true, nil,
					)
					if added != tc.n || next.count != tc.n {
						t.Fatalf("unexpected result: added=%d count=%d", added, next.count)
					}
					w7_1382_sink = next
				})
				t.Logf("%s: allocs=%.1f", tc.name, allocs)
				if allocs > tc.maxAllocs {
					t.Fatalf("%s: allocs=%.1f, want <= %.1f", tc.name, allocs, tc.maxAllocs)
				}
			}

			next, added, _, _ := cowBulkBuildAppend(
				priv, "", false, nil, muts, plan, admitted, true, nil,
			)
			if added != tc.n {
				t.Fatalf("added=%d want %d", added, tc.n)
			}
			w7_1382_mutateInputInPlace(muts)
			w7_1382_verifyEntries(t, tc.name, next.runs[0].entries, want)
		})
	}

	// Compacting 8-way merge path with prebuilt == nil and N=2500 16B keys + 64B vals.
	t.Run("compacting_8way_prebuilt_nil_N2500", func(t *testing.T) {
		const runSize = 2500
		oldRuns := make([]cowBulkRun, cowBulkTierFanout-1)
		for r := 0; r < cowBulkTierFanout-1; r++ {
			batch := w7_1382_make16BKeyBatch(runSize, 64, uint64(r*runSize))
			ents := make([]cowDeltaEntry, len(batch))
			for i, m := range batch {
				ents[i] = cowDeltaEntry{key: string(m.Key), value: cowEncodeValue(m)}
			}
			oldRuns[r] = cowBulkRun{
				minKey:  ents[0].key,
				maxKey:  ents[len(ents)-1].key,
				entries: ents,
				tier:    0,
			}
		}
		oldBulk := &cowBulkRuns{
			runs:   oldRuns,
			count:  (cowBulkTierFanout - 1) * runSize,
			minKey: oldRuns[0].minKey,
			maxKey: oldRuns[len(oldRuns)-1].maxKey,
		}
		newBatch := w7_1382_make16BKeyBatch(runSize, 64, uint64((cowBulkTierFanout-1)*runSize))
		wantNew := w7_1382_cloneMutations(newBatch)
		admitted := w7_1382_admittedPayload(newBatch)
		plan, ok := cowBulkPlanAppend(oldBulk, len(newBatch))
		if !ok || !plan.compact {
			t.Fatalf("expected compacting plan, got %+v ok=%v", plan, ok)
		}
		priv := new(btree.Map[string, cowValue])

		if !testRaceEnabled && bytesToStringZeroCopy && strconv.IntSize == 64 {
			allocs := testing.AllocsPerRun(5, func() {
				next, added, _, _ := cowBulkBuildAppend(
					priv, "", false, oldBulk, newBatch, plan, admitted, true, nil,
				)
				if added != runSize || next.count != cowBulkTierFanout*runSize {
					t.Fatalf("unexpected result: added=%d count=%d", added, next.count)
				}
				w7_1382_sink = next
			})
			t.Logf("compacting_8way_prebuilt_nil allocs=%.1f", allocs)
			if allocs > 16 {
				t.Fatalf("compacting_8way_prebuilt_nil allocs=%.1f, want <= 16", allocs)
			}
		}

		next, added, _, _ := cowBulkBuildAppend(
			priv, "", false, oldBulk, newBatch, plan, admitted, true, nil,
		)
		if added != runSize || next.count != cowBulkTierFanout*runSize {
			t.Fatalf("unexpected result: added=%d count=%d", added, next.count)
		}
		w7_1382_mutateInputInPlace(newBatch)
		tail := next.runs[0].entries[(cowBulkTierFanout-1)*runSize:]
		w7_1382_verifyEntries(t, "compacting_tail", tail, wantNew)
	})
}

func TestCOWBulkBuildAppendEdgeBoundariesAndMixedKeys_W7_1382(t *testing.T) {
	rng := rand.New(rand.NewSource(1382))

	t.Run("cliff_32752_to_32768", func(t *testing.T) {
		// 2184 x 15B = 32,760B (inside (32752, 32768)), 2048 x 16B = 32,768B,
		// and 2047 x 16B + 15B = 32,767B.
		buildFixed := func(count, keyLen, lastKeyLen, valLen int) []COWMutation {
			out := make([]COWMutation, count)
			for i := 0; i < count; i++ {
				kl := keyLen
				if i == count-1 && lastKeyLen > 0 {
					kl = lastKeyLen
				}
				k := make([]byte, kl)
				copy(k, fmt.Sprintf("%08d", i))
				var v []byte
				if valLen > 0 {
					v = bytes.Repeat([]byte{byte(i)}, valLen)
				}
				out[i] = COWMutation{Key: k, Value: v, Flags: node.FlagInline}
			}
			return out
		}
		for _, tc := range []struct {
			name                          string
			count, keyLen, lastKL, valLen int
		}{
			{"2184x15B_empty", 2184, 15, 0, 0},
			{"2184x15B_val39", 2184, 15, 0, 39},
			{"2048x16B_empty", 2048, 16, 0, 0},
			{"32767B_boundary", 2048, 16, 15, 0},
			{"32753B_boundary", 2048, 16, 1, 0},
			{"368x16B_val64_adversarial", 368, 16, 0, 64},
		} {
			t.Run(tc.name, func(t *testing.T) {
				muts := buildFixed(tc.count, tc.keyLen, tc.lastKL, tc.valLen)
				want := w7_1382_cloneMutations(muts)
				admitted := w7_1382_admittedPayload(muts)
				plan, ok := cowBulkPlanAppend(nil, len(muts))
				if !ok {
					t.Fatal("cowBulkPlanAppend failed")
				}
				priv := new(btree.Map[string, cowValue])
				next, added, _, _ := cowBulkBuildAppend(
					priv, "", false, nil, muts, plan, admitted, true, nil,
				)
				if added != tc.count {
					t.Fatalf("added=%d want %d", added, tc.count)
				}
				w7_1382_mutateInputInPlace(muts)
				w7_1382_verifyEntries(t, tc.name, next.runs[0].entries, want)
			})
		}
	})

	t.Run("zero_length_and_mixed_key_val_lengths", func(t *testing.T) {
		keyLens := []int{0, 1, 8, 15, 16, 24, 32, 64, 128, 513, 4096}
		seen := make(map[string]struct{}, 300)
		var keys []string
		// Include empty key once.
		keys = append(keys, "")
		seen[""] = struct{}{}
		for i := 0; i < 300; i++ {
			kl := keyLens[1+rng.Intn(len(keyLens)-1)]
			b := make([]byte, kl)
			prefix := fmt.Sprintf("k%04d", i)
			for j := 0; j < kl; j++ {
				if j < len(prefix) {
					b[j] = prefix[j]
				} else {
					b[j] = byte('a' + (i+j)%26)
				}
			}
			ks := string(b)
			if _, dup := seen[ks]; !dup {
				seen[ks] = struct{}{}
				keys = append(keys, ks)
			}
		}
		sort.Strings(keys)
		muts := make([]COWMutation, len(keys))
		for i, k := range keys {
			switch i % 5 {
			case 0:
				muts[i] = COWMutation{Key: []byte(k), Flags: node.FlagInline}
			case 1:
				muts[i] = COWMutation{Key: []byte(k), Flags: node.FlagTombstone}
			case 2:
				muts[i] = COWMutation{Key: []byte(k), Value: bytes.Repeat([]byte{'v'}, 39), Flags: node.FlagInline}
			case 3:
				muts[i] = COWMutation{
					Key:      []byte(k),
					Ptr:      page.ValuePtr{FileID: 3, Offset: uint64(i * 64), Length: 64},
					Revision: page.EntryRevision(i + 1),
					Flags:    node.FlagPointer,
				}
			case 4:
				muts[i] = COWMutation{Key: []byte(k), Value: bytes.Repeat([]byte{'x'}, 600), Flags: node.FlagInline}
			}
		}
		want := w7_1382_cloneMutations(muts)
		admitted := w7_1382_admittedPayload(muts)
		plan, ok := cowBulkPlanAppend(nil, len(muts))
		if !ok {
			t.Fatal("cowBulkPlanAppend failed")
		}
		priv := new(btree.Map[string, cowValue])
		next, added, _, _ := cowBulkBuildAppend(
			priv, "", false, nil, muts, plan, admitted, true, nil,
		)
		if added != len(muts) {
			t.Fatalf("added=%d want %d", added, len(muts))
		}
		w7_1382_mutateInputInPlace(muts)
		w7_1382_verifyEntries(t, "mixed", next.runs[0].entries, want)
	})
}

func TestCOWBulkPayloadBudgetInvariantExhaustive_W7_1382(t *testing.T) {
	// Verify actualCharge() <= admittedPayload across batch sizes 1..5000,
	// key sizes 0, 1, 8, 15, 16, 24, 32, 64, 128, 513, 4096, empty/constant/
	// exact-class/inline/tombstone/pointer values, and mixed key lengths.
	checkBatch := func(t *testing.T, label string, muts []COWMutation) {
		t.Helper()
		want := w7_1382_cloneMutations(muts)
		admitted := w7_1382_admittedPayload(muts)
		enc := cowBulkInitPayloadEncoder(muts, admitted)
		got := make([]cowDeltaEntry, len(muts))
		for i, m := range muts {
			got[i] = enc.encode(i, m)
		}
		actual := enc.actualCharge()
		if actual > admitted {
			t.Fatalf("%s: actualPayload=%d > admittedPayload=%d (n=%d)", label, actual, admitted, len(muts))
		}
		w7_1382_mutateInputInPlace(muts)
		w7_1382_verifyEntries(t, label, got, want)
	}

	batchSizes := []int{1, 2, 15, 16, 31, 32, 33, 64, 128, 368, 511, 512, 513, 1000, 2048, 2183, 2184, 2500, 3000, 3500, 4095, 4096, 5000}
	keySizes := []int{0, 1, 8, 15, 16, 24, 32, 64, 128, 513, 4096}
	valShapes := []struct {
		name   string
		valLen int
		flags  byte
		ptr    bool
	}{
		{"empty_inline", 0, node.FlagInline, false},
		{"empty_tombstone", 0, node.FlagTombstone, false},
		{"val39_exact64", 39, node.FlagInline, false},
		{"val50", 50, node.FlagInline, false},
		{"val64", 64, node.FlagInline, false},
		{"val103_exact128", 103, node.FlagInline, false},
		{"ptr_only", 0, node.FlagPointer, true},
	}

	// Uniform key/val sizes across all batch sizes (keeping 4096B keys bounded in batch size for fast runtime).
	for _, ks := range keySizes {
		for _, vs := range valShapes {
			for _, n := range batchSizes {
				if ks == 0 && n > 1 {
					continue
				}
				if ks >= 513 && n > 513 {
					continue
				}
				muts := make([]COWMutation, n)
				for i := 0; i < n; i++ {
					var k []byte
					if ks > 0 {
						k = make([]byte, ks)
						copy(k, fmt.Sprintf("%08d", i))
					}
					var v []byte
					if vs.valLen > 0 {
						v = make([]byte, vs.valLen)
						v[0] = byte(i)
						v[vs.valLen-1] = byte(i >> 8)
					}
					var ptr page.ValuePtr
					var rev page.EntryRevision
					if vs.ptr {
						ptr = page.ValuePtr{FileID: 1, Offset: uint64(i * 64), Length: 64}
						rev = page.EntryRevision(i + 1)
					}
					muts[i] = COWMutation{Key: k, Value: v, Ptr: ptr, Revision: rev, Flags: vs.flags}
				}
				checkBatch(t, fmt.Sprintf("n=%d/k=%d/%s", n, ks, vs.name), muts)
			}
		}
	}

	// Mixed key lengths & value shapes across varied batch sizes (including boundary sizes).
	rng := rand.New(rand.NewSource(9701382))
	for _, n := range []int{17, 64, 255, 513, 2184, 2500, 3500, 4095, 5000} {
		muts := make([]COWMutation, n)
		for i := 0; i < n; i++ {
			kl := keySizes[1+rng.Intn(len(keySizes)-2)] // 1..513B
			if i == 0 && n > 10 {
				kl = 0
			}
			var k []byte
			if kl > 0 {
				k = make([]byte, kl)
				copy(k, fmt.Sprintf("%08d", i))
			}
			vs := valShapes[rng.Intn(len(valShapes))]
			var v []byte
			if vs.valLen > 0 {
				v = make([]byte, vs.valLen)
				v[0] = byte(i)
			}
			var ptr page.ValuePtr
			var rev page.EntryRevision
			if vs.ptr {
				ptr = page.ValuePtr{FileID: 2, Offset: uint64(i * 32), Length: 32}
				rev = page.EntryRevision(i + 1)
			}
			muts[i] = COWMutation{Key: k, Value: v, Ptr: ptr, Revision: rev, Flags: vs.flags}
		}
		checkBatch(t, fmt.Sprintf("mixed/n=%d", n), muts)
	}

	// Mixed rawInline compaction headroom isolation: even when admittedPayload
	// includes extra normCharge reserved for older rawInline tail runs, the
	// encoder must never exceed the entries-only payload charge.
	t.Run("rawinline_norm_charge_isolation", func(t *testing.T) {
		muts := w7_1382_make16BKeyBatch(2500, 64, 5_000_000)
		entriesOnlyAdmitted := w7_1382_admittedPayload(muts)
		admittedWithNorm := entriesOnlyAdmitted + 65536
		enc := cowBulkInitPayloadEncoder(muts, admittedWithNorm)
		for i, m := range muts {
			_ = enc.encode(i, m)
		}
		if got := enc.actualCharge(); got > entriesOnlyAdmitted {
			t.Fatalf("encoder consumed rawInline normCharge: actual=%d > entriesOnly=%d (admittedWithNorm=%d)",
				got, entriesOnlyAdmitted, admittedWithNorm)
		}
	})
}

func TestCOWBulkChunkCursorLinearLookahead_W7_1382(t *testing.T) {
	// Regression test for PR #1390 review thread PRRT_kwDOWSOVKs7Ix1-k:
	// a sorted batch with 4095x16B keys followed by 4096x512B keys (empty inline
	// values) must pack in O(N) lookahead work without rescanning the remaining
	// stream on each refill, while preserving actualPayload <= admittedPayload
	// and low allocation counts across both groups.
	makeGroupBatch := func(nSmall, smallLen, nLarge, largeLen, nTail, tailLen int) []COWMutation {
		total := nSmall + nLarge + nTail
		out := make([]COWMutation, total)
		smallBuf := make([]byte, nSmall*smallLen)
		largeBuf := make([]byte, nLarge*largeLen)
		tailBuf := make([]byte, nTail*tailLen)
		for i := 0; i < nSmall; i++ {
			k := smallBuf[i*smallLen : (i+1)*smallLen]
			copy(k[0:8], "a/small/")
			binary.BigEndian.PutUint64(k[8:16], uint64(i))
			out[i] = COWMutation{Key: k, Flags: node.FlagInline}
		}
		for i := 0; i < nLarge; i++ {
			k := largeBuf[i*largeLen : (i+1)*largeLen]
			if largeLen >= 16 {
				copy(k[0:8], "b/large/")
				binary.BigEndian.PutUint64(k[8:16], uint64(i))
				for j := 16; j < largeLen; j++ {
					k[j] = byte((i + j) & 0xff)
				}
			} else {
				copy(k, fmt.Sprintf("b%0*d", largeLen-1, i))
			}
			out[nSmall+i] = COWMutation{Key: k, Flags: node.FlagInline}
		}
		for i := 0; i < nTail; i++ {
			k := tailBuf[i*tailLen : (i+1)*tailLen]
			copy(k[0:8], "c/tail//")
			binary.BigEndian.PutUint64(k[8:16], uint64(i))
			for j := 16; j < tailLen; j++ {
				k[j] = byte((i + j) & 0xff)
			}
			out[nSmall+nLarge+i] = COWMutation{Key: k, Flags: node.FlagInline}
		}
		return out
	}

	cases := []struct {
		name      string
		nSmall    int
		smallLen  int
		nLarge    int
		largeLen  int
		nTail     int
		tailLen   int
		maxAllocs float64
	}{
		{name: "4095x16B_plus_4096x512B", nSmall: 4095, smallLen: 16, nLarge: 4096, largeLen: 512, maxAllocs: 32},
		{name: "4095x16B_plus_4097x512B", nSmall: 4095, smallLen: 16, nLarge: 4097, largeLen: 512, maxAllocs: 32},
		{name: "8190x16B_plus_8192x512B", nSmall: 8190, smallLen: 16, nLarge: 8192, largeLen: 512, maxAllocs: 32},
		{name: "4095x16B_plus_128x32768B_plus_15x512B", nSmall: 4095, smallLen: 16, nLarge: 128, largeLen: 32768, nTail: 15, tailLen: 512, maxAllocs: 48},
		{name: "2000x16B_plus_16x15B_step3", nSmall: 2000, smallLen: 16, nLarge: 16, largeLen: 15, maxAllocs: 70},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			muts := makeGroupBatch(tc.nSmall, tc.smallLen, tc.nLarge, tc.largeLen, tc.nTail, tc.tailLen)
			want := w7_1382_cloneMutations(muts)
			admitted := w7_1382_admittedPayload(muts)

			enc := cowBulkInitPayloadEncoder(muts, admitted)
			got := make([]cowDeltaEntry, len(muts))
			for i, m := range muts {
				got[i] = enc.encode(i, m)
			}
			if actual := enc.actualCharge(); actual > admitted {
				t.Fatalf("%s: actualPayload=%d > admittedPayload=%d", tc.name, actual, admitted)
			}

			plan, ok := cowBulkPlanAppend(nil, len(muts))
			if !ok {
				t.Fatal("cowBulkPlanAppend failed")
			}
			priv := new(btree.Map[string, cowValue])
			if !testRaceEnabled && bytesToStringZeroCopy && strconv.IntSize == 64 {
				allocs := testing.AllocsPerRun(5, func() {
					next, added, _, _ := cowBulkBuildAppend(
						priv, "", false, nil, muts, plan, admitted, true, nil,
					)
					if added != len(muts) || next.count != len(muts) {
						t.Fatalf("unexpected result: added=%d count=%d", added, next.count)
					}
					w7_1382_sink = next
				})
				t.Logf("%s: allocs=%.1f", tc.name, allocs)
				if allocs > tc.maxAllocs {
					t.Fatalf("%s: allocs=%.1f, want <= %.1f", tc.name, allocs, tc.maxAllocs)
				}
			}

			w7_1382_mutateInputInPlace(muts)
			w7_1382_verifyEntries(t, tc.name, got, want)
		})
	}
}

func BenchmarkCOWBulkBuildAppend_3500Keys16B(b *testing.B) {
	cases := []struct {
		name   string
		n      int
		valLen int
	}{
		{name: "val64B", n: 3500, valLen: 64},
		{name: "val50B", n: 3500, valLen: 50},
		{name: "val39B_exact64", n: 3500, valLen: 39},
		{name: "emptyVal", n: 3500, valLen: 0},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			muts := w7_1382_make16BKeyBatch(tc.n, tc.valLen, 1_000_000)
			admitted := w7_1382_admittedPayload(muts)
			plan, ok := cowBulkPlanAppend(nil, len(muts))
			if !ok {
				b.Fatal("cowBulkPlanAppend failed")
			}
			priv := new(btree.Map[string, cowValue])
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				next, added, _, _ := cowBulkBuildAppend(
					priv, "", false, nil, muts, plan, admitted, true, nil,
				)
				if added != tc.n {
					b.Fatalf("added=%d want %d", added, tc.n)
				}
				w7_1382_sink = next
			}
		})
	}
}
