package memtable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"testing"

	"treedb.dev/internal/node"
)

func TestCOWBulkBloomHashParityAndZeroAlloc(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 24, 31, 32, 33, 47, 48, 49, 63, 64, 65, 96, 128, 257}
	rng := rand.New(rand.NewSource(1260))

	if cowBulkBloomHashBytes(nil) != cowBulkBloomHashString("") {
		t.Fatalf("nil vs empty string hash mismatch")
	}
	if cowBulkBloomHashBytes([]byte{}) != cowBulkBloomHashString("") {
		t.Fatalf("empty slice vs empty string hash mismatch")
	}

	for _, n := range lengths {
		buf := make([]byte, n)
		for i := range buf {
			buf[i] = byte(rng.Intn(256))
		}
		s := string(buf)
		hb := cowBulkBloomHashBytes(buf)
		hs := cowBulkBloomHashString(s)
		if hb != hs {
			t.Fatalf("len=%d: hashBytes=%#x != hashString=%#x", n, hb, hs)
		}
		// Flip one bit and verify hash changes (non-degenerate).
		if n > 0 {
			buf[n/2] ^= 0x01
			if cowBulkBloomHashBytes(buf) == hb {
				t.Fatalf("len=%d: flipping bit did not change hash %#x", n, hb)
			}
		}
	}

	if !testRaceEnabled {
		key := []byte("acct/0000000000123456/balance")
		keyStr := string(key)
		entries := []cowDeltaEntry{{key: keyStr, value: cowEmptyInlineValue}}
		bloom := cowBulkBloomBuildEntries(entries)
		var sink uint64
		var bSink bool
		if allocs := testing.AllocsPerRun(50, func() {
			sink ^= cowBulkBloomHashBytes(key)
			sink ^= cowBulkBloomHashString(keyStr)
			bSink = bloom.mayContainBytes(key)
		}); allocs != 0 {
			t.Fatalf("bloom hash/probe allocated %.2f times/op, want 0 (sink=%d b=%v)", allocs, sink, bSink)
		}
	}
}

func TestCOWBulkBloomZeroFalseNegativesAndFPRate(t *testing.T) {
	// Empty filter: zero words, zero charge, conservatively returns true.
	empty := cowBulkBloomBuildEntries(nil)
	if len(empty.words) != 0 || cowBulkBloomCharge(0) != 0 {
		t.Fatalf("empty bloom unexpected words=%d charge=%d", len(empty.words), cowBulkBloomCharge(0))
	}
	if !empty.mayContainBytes([]byte("anything")) {
		t.Fatal("empty bloom must conservatively return true")
	}

	// Test small, medium, worst-case exact-12-bits/key boundary (5461 -> 1024 words),
	// and large (100k keys) runs.
	sizes := []int{1, 5, 6, 64, 128, 2500, 5461, 100000}
	for _, n := range sizes {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			entries := make([]cowDeltaEntry, n)
			for i := 0; i < n; i++ {
				var k string
				if i == 0 && n > 1 {
					k = ""
				} else {
					k = fmt.Sprintf("acct/%08d/field/%04d", i, i%997)
				}
				entries[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
			}
			bloom := cowBulkBloomBuildEntries(entries)
			if len(bloom.words) != cowBulkBloomWords(n) {
				t.Fatalf("words=%d want %d", len(bloom.words), cowBulkBloomWords(n))
			}
			if want := cowAllocation(uint64(len(bloom.words)) * 8); cowBulkBloomCharge(n) != want {
				t.Fatalf("charge=%d want %d", cowBulkBloomCharge(n), want)
			}

			// Zero false negatives across every inserted key.
			for i := range entries {
				if !bloom.mayContainBytes([]byte(entries[i].key)) {
					t.Fatalf("false negative at i=%d key=%q", i, entries[i].key)
				}
			}

			// Measure empirical FP rate on unseen keys for meaningful sizes.
			if n >= 64 {
				const probes = 100000
				fps := 0
				var keyBuf [32]byte
				copy(keyBuf[:8], "unseen//")
				for i := 0; i < probes; i++ {
					binary.BigEndian.PutUint64(keyBuf[8:16], uint64(i))
					binary.BigEndian.PutUint64(keyBuf[16:24], uint64(n))
					binary.BigEndian.PutUint64(keyBuf[24:32], uint64(i)*0x9e3779b97f4a7c15)
					if bloom.mayContainBytes(keyBuf[:]) {
						fps++
					}
				}
				fpRate := float64(fps) / float64(probes)
				if fpRate > 0.02 {
					t.Fatalf("n=%d: empirical FP rate=%.4f (%d/%d) exceeds 2%%", n, fpRate, fps, probes)
				}
			}
		})
	}
}

func TestCOWBulkBloomChargeMonotonicityAndBounds(t *testing.T) {
	if cowBulkBloomCharge(0) != 0 || cowBulkBloomCharge(-1) != 0 {
		t.Fatalf("non-positive entry count must return 0 charge")
	}
	if cowBulkBloomCharge(math.MaxInt) != math.MaxUint64 {
		t.Fatalf("overflow entry count must saturate to MaxUint64")
	}

	// Verify monotonic charge across key counts spanning 32B..512KiB bloom tables
	// (including the 32KiB allocation boundary).
	var prev uint64
	testCounts := []int{
		1, 2, 5, 6, 10, 11, 64, 128, 256, 512, 554, 640, 656, 1024, 2500,
		5461, 5462, 10922, 10923, 20000, 21845, 21846, 43690, 43691, 100000, 200000,
	}
	for _, n := range testCounts {
		c := cowBulkBloomCharge(n)
		if c < prev {
			t.Fatalf("non-monotonic charge at n=%d: %d < %d", n, c, prev)
		}
		words := cowBulkBloomWords(n)
		if words == 0 || words&(words-1) != 0 {
			t.Fatalf("n=%d: words=%d is not a positive power of 2", n, words)
		}
		if c != cowAllocation(uint64(words)*8) {
			t.Fatalf("n=%d: charge=%d != cowAllocation(%d)", n, c, uint64(words)*8)
		}
		prev = c
	}
}

func TestCOWBulkBloomBudgetAccountingAndReconciliation(t *testing.T) {
	t.Run("prebuilt_measure_adopt_and_owned_values", func(t *testing.T) {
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
				Key:   []byte(fmt.Sprintf("a/%08d", i)),
				Value: []byte(fmt.Sprintf("seed-%04d", i)),
				Flags: node.FlagInline,
			}
		}
		p0, err := w.Prepare(seed, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("Prepare(seed): %v", err)
		}
		root = p0.Publish()

		// Verify MeasureCOWPrebuiltBulk includes cowBulkBloomCharge and
		// BuildCOWPrebuiltBulk / BuildCOWPrebuiltBulkOwnedValues populate bloom.
		for _, owned := range []bool{false, true} {
			batch := make([]COWMutation, 128)
			prefix := "b0"
			if owned {
				prefix = "b1"
			}
			for i := range batch {
				batch[i] = COWMutation{
					Key:   []byte(fmt.Sprintf("%s/%08d", prefix, i)),
					Value: []byte(fmt.Sprintf("val-%s-%04d", prefix, i)),
					Flags: node.FlagInline,
				}
			}
			pc, sc, ok := MeasureCOWPrebuiltBulk(batch)
			if !ok {
				t.Fatalf("owned=%v MeasureCOWPrebuiltBulk failed", owned)
			}
			wantSC := cowDeltaCharge(len(batch)) + cowBulkBloomCharge(len(batch))
			if sc != wantSC {
				t.Fatalf("owned=%v sliceCharge=%d want %d", owned, sc, wantSC)
			}
			var pb *COWPrebuiltBulk
			if owned {
				pb = BuildCOWPrebuiltBulkOwnedValues(batch, pc, 0)
			} else {
				pb = BuildCOWPrebuiltBulk(batch, pc)
			}
			if pb == nil || len(pb.bloom.words) != cowBulkBloomWords(len(batch)) || pb.sliceCharge != wantSC {
				t.Fatalf("owned=%v invalid prebuilt bloom: words=%d sliceCharge=%d wantSC=%d",
					owned, len(pb.bloom.words), pb.sliceCharge, wantSC)
			}
			est, err := w.Estimate(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("owned=%v Estimate: %v", owned, err)
			}
			p, err := w.Prepare(batch, COWPrepareOptions{KnownBrandNewKeys: true, PrebuiltBulk: pb})
			if err != nil {
				t.Fatalf("owned=%v Prepare: %v", owned, err)
			}
			if p.Charge() != est {
				t.Fatalf("owned=%v Charge=%+v != Estimate=%+v", owned, p.Charge(), est)
			}
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next

			// Verify O(1) adoption reused the exact prebuilt bloom backing slice.
			adopted := &root.bulk.runs[len(root.bulk.runs)-1]
			if len(adopted.bloom.words) == 0 || &adopted.bloom.words[0] != &pb.bloom.words[0] {
				t.Fatalf("owned=%v expected adopted run to reuse prebuilt bloom backing", owned)
			}
			for _, m := range batch {
				rec, found := root.Get(m.Key)
				if !found || rec.Value != string(m.Value) {
					t.Fatalf("owned=%v Get(%q)=(%+v,%v) want %q", owned, m.Key, rec, found, m.Value)
				}
			}
		}
	})

	t.Run("compact_dedup_reconciles_smaller_bloom_charge", func(t *testing.T) {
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

		// Append 8 batches of the EXACT SAME 128 keys!
		// On batch 7 (8th batch), base-8 compaction plans mergeMaxLen = 1024
		// (cowBulkBloomWords(1024) = 256 words = 2048B), while deduplicated
		// len(merged) = 128 (cowBulkBloomWords(128) = 32 words = 256B).
		// Verify reconcileNodes refunds the exact unused bloom charge!
		const batchN = 128
		for batchIdx := 0; batchIdx < cowBulkTierFanout; batchIdx++ {
			batch := make([]COWMutation, batchN)
			for i := 0; i < batchN; i++ {
				batch[i] = COWMutation{
					Key:   []byte(fmt.Sprintf("hot/%06d", i)),
					Value: []byte(fmt.Sprintf("gen-%02d-%04d", batchIdx, i)),
					Flags: node.FlagInline,
				}
			}
			est, err := w.Estimate(batch, COWPrepareOptions{})
			if err != nil {
				t.Fatalf("batch %d Estimate: %v", batchIdx, err)
			}
			beforeStats := b.Stats()
			if batchIdx == cowBulkTierFanout-1 {
				// First verify Cancel() after compacted bloom reconciliation returns
				// exact pre-prepare budget stats with zero leaked bytes.
				pCancel, err := w.Prepare(batch, COWPrepareOptions{})
				if err != nil {
					t.Fatalf("batch %d Prepare(cancel): %v", batchIdx, err)
				}
				maxBloom := cowBulkBloomCharge(cowBulkTierFanout * batchN)
				actualBloom := cowBulkBloomCharge(batchN)
				maxSuffix8 := cowBulkSuffix8PlannedSliceCharge(cowBulkTierFanout * batchN)
				actualSuffix8 := cowBulkSuffix8SliceCharge(batchN)
				if actualBloom >= maxBloom || (bytesToStringZeroCopy && actualSuffix8 >= maxSuffix8) {
					ret := pCancel.Cancel()
					ret.Drain()
					t.Fatalf("test precondition failed: actualBloom=%d >= maxBloom=%d or actualSuffix8=%d >= maxSuffix8=%d",
						actualBloom, maxBloom, actualSuffix8, maxSuffix8)
				}
				wantNodes := est.Nodes - (maxBloom - actualBloom) - (maxSuffix8 - actualSuffix8)
				if pCancel.Charge().Nodes != wantNodes {
					ret := pCancel.Cancel()
					ret.Drain()
					t.Fatalf("cancelled compacted Nodes=%d want %d", pCancel.Charge().Nodes, wantNodes)
				}
				ret := pCancel.Cancel()
				ret.Drain()
				if afterCancel := b.Stats(); afterCancel.TotalBytes != beforeStats.TotalBytes || afterCancel.ReservedBytes != beforeStats.ReservedBytes || afterCancel.HistoryBytes != beforeStats.HistoryBytes {
					t.Fatalf("Cancel after compacted bloom reconciliation leaked stats: before=%+v after=%+v", beforeStats, afterCancel)
				}
			}
			p, err := w.Prepare(batch, COWPrepareOptions{})
			if err != nil {
				t.Fatalf("batch %d Prepare: %v", batchIdx, err)
			}
			if batchIdx == cowBulkTierFanout-1 {
				maxBloom := cowBulkBloomCharge(cowBulkTierFanout * batchN)
				actualBloom := cowBulkBloomCharge(batchN)
				maxSuffix8 := cowBulkSuffix8PlannedSliceCharge(cowBulkTierFanout * batchN)
				actualSuffix8 := cowBulkSuffix8SliceCharge(batchN)
				wantNodes := est.Nodes - (maxBloom - actualBloom) - (maxSuffix8 - actualSuffix8)
				if p.Charge().Nodes != wantNodes {
					t.Fatalf("compacted Nodes=%d want %d (est.Nodes=%d maxBloom=%d actualBloom=%d maxSuffix8=%d actualSuffix8=%d)",
						p.Charge().Nodes, wantNodes, est.Nodes, maxBloom, actualBloom, maxSuffix8, actualSuffix8)
				}
				// Verify ReservedBytes and TotalBytes reflect the reconciled charge exactly.
				during := b.Stats()
				if during.ReservedBytes != p.Charge().Total() || during.TotalBytes-beforeStats.TotalBytes != p.Charge().Total() {
					t.Fatalf("reconciled budget mismatch: before=%+v during=%+v charge=%+v", beforeStats, during, p.Charge())
				}
			}
			next := p.Publish()
			ret := root.Release()
			ret.Drain()
			root = next
		}
		if root.bulk == nil || len(root.bulk.runs) != 1 || len(root.bulk.runs[0].entries) != batchN {
			t.Fatalf("unexpected compacted bulk state: %+v", root.bulk)
		}
		if gotWords := len(root.bulk.runs[0].bloom.words); gotWords != cowBulkBloomWords(batchN) {
			t.Fatalf("compacted bloom words=%d want %d", gotWords, cowBulkBloomWords(batchN))
		}
		for i := 0; i < batchN; i++ {
			k := []byte(fmt.Sprintf("hot/%06d", i))
			wantV := fmt.Sprintf("gen-%02d-%04d", cowBulkTierFanout-1, i)
			rec, ok := root.Get(k)
			if !ok || rec.Value != wantV {
				t.Fatalf("Get(%q)=(%+v,%v) want %q", k, rec, ok, wantV)
			}
		}
	})

	t.Run("tight_budget_capacity_refusal_and_exact_fit", func(t *testing.T) {
		limits := DefaultCOWLimits()
		b, w := cowTestWriter(t, limits)
		defer func() {
			cowTestClose(w)
			b.Close()
			if got := b.Stats(); got.TotalBytes != 0 {
				t.Fatalf("tight budget leaked: %+v", got)
			}
		}()

		seed := make([]COWMutation, cowBulkMinTreeEntries)
		for i := range seed {
			seed[i] = COWMutation{
				Key:   []byte(fmt.Sprintf("t/%06d", i)),
				Value: []byte(fmt.Sprintf("v-%04d", i)),
				Flags: node.FlagInline,
			}
		}
		rSeed := cowTestPublish(t, w, seed)
		defer cowTestRelease(rSeed)

		bulkBatch := make([]COWMutation, 128)
		for i := range bulkBatch {
			bulkBatch[i] = COWMutation{
				Key:   []byte(fmt.Sprintf("u/%06d", i)),
				Value: []byte(fmt.Sprintf("bv-%04d", i)),
				Flags: node.FlagInline,
			}
		}
		if _, ok := w.canUseBulkRun(bulkBatch, COWPrepareOptions{KnownBrandNewKeys: true}); !ok {
			t.Fatal("expected bulkBatch to be eligible for bulk run")
		}
		bulkEst, err := w.Estimate(bulkBatch, COWPrepareOptions{KnownBrandNewKeys: true})
		if err != nil {
			t.Fatalf("Estimate(bulk): %v", err)
		}
		if bulkEst.Nodes < cowBulkBloomCharge(len(bulkBatch)) {
			t.Fatalf("bulkEst.Nodes=%d missing bloomCharge=%d", bulkEst.Nodes, cowBulkBloomCharge(len(bulkBatch)))
		}

		// Use ExtraBytes (unrounded) to pin remaining MaxGenerationBytes headroom
		// to exact bulkEst.History()-1 (refusal) and exact bulkEst.History() (fit)
		// while keeping MaxInFlightBytes/MaxGenerationBytes well above canUseBulkRun's cap.
		afterSeed := b.Stats()
		headroom := limits.MaxGenerationBytes - afterSeed.HistoryBytes
		if headroom <= bulkEst.History()+bulkEst.Temporary {
			t.Fatalf("insufficient headroom=%d for bulkEst=%+v", headroom, bulkEst)
		}

		// 1 byte over exact generation capacity (including bloom charge): must refuse.
		shortOpts := COWPrepareOptions{
			KnownBrandNewKeys: true,
			ExtraBytes:        headroom - bulkEst.History() + 1,
		}
		if _, err := w.Prepare(bulkBatch, shortOpts); !errors.Is(err, ErrCOWCapacity) {
			t.Fatalf("expected ErrCOWCapacity when 1B over bulk+bloom charge, got %v", err)
		}

		// Exact generation capacity (including bloom charge): must succeed on bulk path.
		exactOpts := COWPrepareOptions{
			KnownBrandNewKeys: true,
			ExtraBytes:        headroom - bulkEst.History(),
		}
		pExact, err := w.Prepare(bulkBatch, exactOpts)
		if err != nil {
			t.Fatalf("exact-headroom Prepare failed: %v", err)
		}
		rNext := pExact.Publish()
		if rNext.bulk == nil || len(rNext.bulk.runs) != 1 || len(rNext.bulk.runs[0].bloom.words) != cowBulkBloomWords(len(bulkBatch)) {
			cowTestRelease(rNext)
			t.Fatalf("expected published bulk run with bloom filter, got %+v", rNext.bulk)
		}
		cowTestRelease(rNext)
	})
}

func TestCOWBulkRunsGetCorrectnessWithBloom(t *testing.T) {
	// Build 16 overlapping runs spanning the exact same 100k keyspace, mimicking
	// Zipfian updates across tier-1 and tier-0 runs, with shadowing + misses.
	const numRuns = 16
	const perRun = 1024
	const keyspace = 100000

	type wantRec struct {
		val   string
		flags byte
	}
	rng := rand.New(rand.NewSource(12600))
	expected := make(map[string]wantRec, numRuns*perRun)
	runs := make([]cowBulkRun, numRuns)
	totalCount := 0
	var globalMin, globalMax string

	const tombShadowKey = "acct/000042"
	const tombOnlyKey = "acct/077777"

	for r := 0; r < numRuns; r++ {
		keySet := make(map[string]struct{}, perRun)
		// Guarantee every run spans [000000 .. 099999] so minKey/maxKey bounds overlap 100%.
		keySet[fmt.Sprintf("acct/%06d", 0)] = struct{}{}
		keySet[fmt.Sprintf("acct/%06d", keyspace-1)] = struct{}{}
		if r == 3 || r == 11 {
			keySet[""] = struct{}{}
		}
		if r == 2 || r == 14 {
			keySet[tombShadowKey] = struct{}{}
		}
		if r == 12 {
			keySet[tombOnlyKey] = struct{}{}
		}
		for len(keySet) < perRun {
			keySet[fmt.Sprintf("acct/%06d", rng.Intn(keyspace))] = struct{}{}
		}
		keys := make([]string, 0, len(keySet))
		for k := range keySet {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		ents := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			if (r == 14 && k == tombShadowKey) || (r == 12 && k == tombOnlyKey) {
				expected[k] = wantRec{val: "", flags: node.FlagTombstone}
				ents[i] = cowDeltaEntry{
					key:   k,
					value: cowEncodeValue(COWMutation{Key: []byte(k), Flags: node.FlagTombstone}),
				}
				continue
			}
			v := fmt.Sprintf("r%02d-v-%s", r, k)
			expected[k] = wantRec{val: v, flags: node.FlagInline}
			ents[i] = cowDeltaEntry{
				key:   k,
				value: cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}),
			}
		}
		runs[r] = cowBulkRun{
			minKey:  ents[0].key,
			maxKey:  ents[len(ents)-1].key,
			entries: ents,
			bloom:   cowBulkBloomBuildEntries(ents),
		}
		totalCount += len(ents)
		if r == 0 || runs[r].minKey < globalMin {
			globalMin = runs[r].minKey
		}
		if r == 0 || runs[r].maxKey > globalMax {
			globalMax = runs[r].maxKey
		}
	}

	bulk := &cowBulkRuns{
		runs:   runs,
		count:  totalCount,
		minKey: globalMin,
		maxKey: globalMax,
	}

	// Verify every present key (including FlagTombstone entries shadowing older
	// inline values) returns the newest run's exact value and flags.
	for k, want := range expected {
		rec, ok := bulk.getRecord([]byte(k))
		if !ok || rec.Value != want.val || rec.Flags != want.flags {
			t.Fatalf("getRecord(%q)=(%+v,%v) want val=%q flags=%d", k, rec, ok, want.val, want.flags)
		}
	}
	for _, tk := range []string{tombShadowKey, tombOnlyKey} {
		rec, ok := bulk.getRecord([]byte(tk))
		if !ok || rec.Flags != node.FlagTombstone || rec.Value != "" {
			t.Fatalf("tombstone getRecord(%q)=(%+v,%v) want FlagTombstone", tk, rec, ok)
		}
	}

	// Verify misses inside [minKey..maxKey] and outside [minKey..maxKey].
	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("acct/%06d", i*5)
		if _, exists := expected[k]; exists {
			continue
		}
		if rec, ok := bulk.getRecord([]byte(k)); ok {
			t.Fatalf("getRecord(%q) unexpectedly found %+v", k, rec)
		}
	}
	if _, ok := bulk.getRecord([]byte("zzzz/out-of-range")); ok {
		t.Fatal("out-of-range high key unexpectedly found")
	}

	// Verify zero-alloc get on overlapping runs.
	if !testRaceEnabled {
		probeKey := []byte("acct/050001")
		if allocs := testing.AllocsPerRun(50, func() {
			_, _ = bulk.getRecord(probeKey)
		}); allocs != 0 {
			t.Fatalf("(*cowBulkRuns).getRecord allocated %.2f times/op, want 0", allocs)
		}
	}
}

func makeBench16OverlappingRuns(withBloom bool) (bulk *cowBulkRuns, hitLatest, hitOldest, missAll [][]byte) {
	const numRuns = 16
	const perRun = 2048
	const keyspace = 100000
	const probeCount = 4096

	rng := rand.New(rand.NewSource(12601))
	runs := make([]cowBulkRun, numRuns)
	seen := make(map[string]int, numRuns*perRun) // key -> latest run index
	totalCount := 0
	var globalMin, globalMax string

	for r := 0; r < numRuns; r++ {
		keySet := make(map[string]struct{}, perRun)
		// Anchor min and max so every run spans the full 100k account keyspace.
		keySet[fmt.Sprintf("acct/%06d", 0)] = struct{}{}
		keySet[fmt.Sprintf("acct/%06d", keyspace-1)] = struct{}{}
		for len(keySet) < perRun {
			keySet[fmt.Sprintf("acct/%06d", 1+rng.Intn(keyspace-2))] = struct{}{}
		}
		keys := make([]string, 0, len(keySet))
		for k := range keySet {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		ents := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			seen[k] = r
			ents[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		var bloom cowBulkBloom
		if withBloom {
			bloom = cowBulkBloomBuildEntries(ents)
		}
		runs[r] = cowBulkRun{
			minKey:  ents[0].key,
			maxKey:  ents[len(ents)-1].key,
			entries: ents,
			bloom:   bloom,
		}
		totalCount += len(ents)
		if r == 0 || runs[r].minKey < globalMin {
			globalMin = runs[r].minKey
		}
		if r == 0 || runs[r].maxKey > globalMax {
			globalMax = runs[r].maxKey
		}
	}

	bulk = &cowBulkRuns{
		runs:   runs,
		count:  totalCount,
		minKey: globalMin,
		maxKey: globalMax,
	}

	// Collect keys whose latest version is in run 15 (latest) vs run 0 (oldest only),
	// plus missing keys strictly inside [minKey..maxKey].
	latestPool := make([][]byte, 0, perRun)
	oldestPool := make([][]byte, 0, perRun)
	for k, latestRun := range seen {
		if latestRun == numRuns-1 {
			latestPool = append(latestPool, []byte(k))
		} else if latestRun == 0 {
			oldestPool = append(oldestPool, []byte(k))
		}
	}
	missPool := make([][]byte, 0, probeCount)
	for i := 1; i < keyspace-1 && len(missPool) < probeCount; i++ {
		k := fmt.Sprintf("acct/%06d", i)
		if _, ok := seen[k]; !ok {
			missPool = append(missPool, []byte(k))
		}
	}

	fillProbes := func(pool [][]byte) [][]byte {
		out := make([][]byte, probeCount)
		for i := range out {
			out[i] = pool[rng.Intn(len(pool))]
		}
		return out
	}
	return bulk, fillProbes(latestPool), fillProbes(oldestPool), fillProbes(missPool)
}

var cowBulkBloomBenchSink bool

func BenchmarkCOWBulkRunsGet_16OverlappingRuns_HitLatest(b *testing.B) {
	bulk, hitLatest, _, _ := makeBench16OverlappingRuns(true)
	mask := len(hitLatest) - 1
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		_, _, ok := bulk.get(hitLatest[i&mask])
		sink = sink != ok
	}
	cowBulkBloomBenchSink = sink
}

func BenchmarkCOWBulkRunsGet_16OverlappingRuns_MissAll(b *testing.B) {
	bulk, _, _, missAll := makeBench16OverlappingRuns(true)
	mask := len(missAll) - 1
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		_, _, ok := bulk.get(missAll[i&mask])
		sink = sink != ok
	}
	cowBulkBloomBenchSink = sink
}

func BenchmarkCOWBulkRunsGet_16OverlappingRuns_HitOldest(b *testing.B) {
	bulk, _, hitOldest, _ := makeBench16OverlappingRuns(true)
	mask := len(hitOldest) - 1
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		_, _, ok := bulk.get(hitOldest[i&mask])
		sink = sink != ok
	}
	cowBulkBloomBenchSink = sink
}

// cowBulkRunsGetPreBloom is a benchmark-only copy of the exact pre-Bloom
// (*cowBulkRuns).get loop (range checks + binary search without any Bloom hash,
// mask, or empty-filter checks) for an exact, honest before/after comparison.
func cowBulkRunsGetPreBloom(b *cowBulkRuns, key []byte) (cowDeltaEntry, bool, bool) {
	if b == nil || len(b.runs) == 0 {
		return cowDeltaEntry{}, false, false
	}
	if cowKeyCompare(b.maxKey, key) < 0 || cowKeyCompare(b.minKey, key) > 0 {
		return cowDeltaEntry{}, false, false
	}
	for i := len(b.runs) - 1; i >= 0; i-- {
		run := &b.runs[i]
		if cowKeyCompare(run.maxKey, key) < 0 || cowKeyCompare(run.minKey, key) > 0 {
			continue
		}
		if idx, ok := cowDeltaFind(run.entries, key); ok {
			return run.entries[idx], run.rawInline, true
		}
	}
	return cowDeltaEntry{}, false, false
}

func BenchmarkCOWBulkRunsGet_16OverlappingRuns_NoBloomBaseline(b *testing.B) {
	bulk, hitLatest, hitOldest, missAll := makeBench16OverlappingRuns(false)
	cases := []struct {
		name   string
		probes [][]byte
	}{
		{"HitLatest", hitLatest},
		{"MissAll", missAll},
		{"HitOldest", hitOldest},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			mask := len(tc.probes) - 1
			b.ReportAllocs()
			b.ResetTimer()
			var sink bool
			for i := 0; i < b.N; i++ {
				_, _, ok := cowBulkRunsGetPreBloom(bulk, tc.probes[i&mask])
				sink = sink != ok
			}
			cowBulkBloomBenchSink = sink
		})
	}
}

func BenchmarkCOWBulkBloomBuild(b *testing.B) {
	for _, n := range []int{256, 2500, 20000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			muts := makeBenchSecondaryMutations(int64(1260+n), n, 32, 0)
			entries := make([]cowDeltaEntry, len(muts))
			for i, m := range muts {
				entries[i] = cowDeltaEntry{key: string(m.Key), value: cowEmptyInlineValue}
			}
			b.ReportAllocs()
			b.ResetTimer()
			var bloom cowBulkBloom
			for i := 0; i < b.N; i++ {
				bloom = cowBulkBloomBuildEntries(entries)
			}
			cowBulkBloomBenchSink = len(bloom.words) > 0
		})
	}
}
