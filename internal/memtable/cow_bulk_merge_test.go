package memtable

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"treedb.dev/internal/node"
)

func TestCowBulkMergePrebuiltDisjointOverlappingParity(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, numRuns := range []int{2, 3, 5, 7, 8, 9} {
		t.Run(fmt.Sprintf("runs=%d", numRuns), func(t *testing.T) {
			for trial := 0; trial < 20; trial++ {
				tailRuns := make([]cowBulkRun, numRuns-1)
				wantMap := make(map[string]cowValue)
				total := 0
				makeRun := func(r int) []cowDeltaEntry {
					n := 1 + rng.Intn(64)
					keys := make([]string, 0, n)
					// Mix long contiguous runs with overlapping bucket keys and ties.
					bucket := rng.Intn(6)
					for i := 0; i < n; i++ {
						if rng.Intn(5) == 0 {
							bucket = rng.Intn(6)
						}
						k := fmt.Sprintf("b%02d-k%04d", bucket, rng.Intn(200))
						keys = append(keys, k)
					}
					slices.Sort(keys)
					keys = slices.Compact(keys)
					out := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						v := cowEncodeValue(COWMutation{
							Key:   []byte(k),
							Value: []byte(fmt.Sprintf("r%d-t%d-%d", r, trial, i)),
							Flags: node.FlagInline,
						})
						out[i] = cowDeltaEntry{key: k, value: v}
						// Newer run index r wins on key ties.
						wantMap[k] = v
					}
					return out
				}
				for r := 0; r < numRuns-1; r++ {
					ents := makeRun(r)
					tailRuns[r] = cowBulkRun{
						entries: ents,
						minKey:  ents[0].key,
						maxKey:  ents[len(ents)-1].key,
					}
					total += len(ents)
				}
				lastEnts := makeRun(numRuns - 1)
				total += len(lastEnts)
				pb := &COWPrebuiltBulk{
					entries: lastEnts,
					minKey:  lastEnts[0].key,
					maxKey:  lastEnts[len(lastEnts)-1].key,
				}
				got := cowBulkMergePrebuiltDisjoint(tailRuns, pb, total)

				wantKeys := make([]string, 0, len(wantMap))
				for k := range wantMap {
					wantKeys = append(wantKeys, k)
				}
				slices.Sort(wantKeys)
				if len(got) != len(wantKeys) {
					t.Fatalf("trial %d len(got)=%d want %d", trial, len(got), len(wantKeys))
				}
				for i, k := range wantKeys {
					if got[i].key != k || got[i].value != wantMap[k] {
						t.Fatalf("trial %d [%d] got=(%q,%q) want=(%q,%q)", trial, i, got[i].key, got[i].value, k, wantMap[k])
					}
				}
			}
		})
	}
}

func TestCowBulkMergePrebuiltDisjointBinaryAndCommonPrefixEdgeCases(t *testing.T) {
	// Exercise NUL bytes, short keys (0..10B), long shared prefixes (4B, 12B, 20B),
	// exact 8-byte prefix ties, bursty runs, and duplicate precedence across
	// numRuns=2, 4, 8, 9.
	prefixes := []string{"", "p4__", "common-prefix-12", "very-long-common-prefix-24__"}
	suffixPool := []string{
		"", "\x00", "\x00\x00", "\x00\x01", "a", "a\x00", "a\x00\x00", "a\x00\x01",
		"aaaaaaaa", "aaaaaaaa\x00", "aaaaaaaa\x01", "aaaaaaaab", "aaaaaaab",
		"bbbbbbbb1", "bbbbbbbb2", "bbbbbbbb3", "\xff", "\xff\x00", "\xff\xff",
	}
	rng := rand.New(rand.NewSource(777))
	for _, pfx := range prefixes {
		for _, numRuns := range []int{2, 4, 8, 9} {
			for trial := 0; trial < 10; trial++ {
				tailRuns := make([]cowBulkRun, numRuns-1)
				wantMap := make(map[string]cowValue)
				total := 0
				makeRun := func(r int) []cowDeltaEntry {
					keys := make([]string, 0, len(suffixPool))
					for _, sfx := range suffixPool {
						if rng.Intn(2) == 0 {
							keys = append(keys, pfx+sfx)
						}
					}
					if len(keys) == 0 {
						keys = append(keys, pfx+suffixPool[rng.Intn(len(suffixPool))])
					}
					slices.Sort(keys)
					keys = slices.Compact(keys)
					out := make([]cowDeltaEntry, len(keys))
					for i, k := range keys {
						v := cowEncodeValue(COWMutation{
							Key:   []byte(k),
							Value: []byte(fmt.Sprintf("r%d-t%d-%d", r, trial, i)),
							Flags: node.FlagInline,
						})
						out[i] = cowDeltaEntry{key: k, value: v}
						wantMap[k] = v
					}
					return out
				}
				for r := 0; r < numRuns-1; r++ {
					ents := makeRun(r)
					tailRuns[r] = cowBulkRun{entries: ents, minKey: ents[0].key, maxKey: ents[len(ents)-1].key}
					total += len(ents)
				}
				lastEnts := makeRun(numRuns - 1)
				total += len(lastEnts)
				pb := &COWPrebuiltBulk{entries: lastEnts, minKey: lastEnts[0].key, maxKey: lastEnts[len(lastEnts)-1].key}
				got := cowBulkMergePrebuiltDisjoint(tailRuns, pb, total)

				wantKeys := make([]string, 0, len(wantMap))
				for k := range wantMap {
					wantKeys = append(wantKeys, k)
				}
				slices.Sort(wantKeys)
				if len(got) != len(wantKeys) {
					t.Fatalf("pfx=%q runs=%d trial=%d len(got)=%d want %d", pfx, numRuns, trial, len(got), len(wantKeys))
				}
				for i, k := range wantKeys {
					if got[i].key != k || got[i].value != wantMap[k] {
						t.Fatalf("pfx=%q runs=%d trial=%d [%d] got=(%q,%q) want=(%q,%q)", pfx, numRuns, trial, i, got[i].key, got[i].value, k, wantMap[k])
					}
				}
			}
		}
	}
}

func TestBuildCOWPrebuiltBulkChunkedEmptyInlineParity(t *testing.T) {
	// Verify chunked key-arena packing for exact power-of-2 key lengths (16B, 32B, 64B)
	// and small batches (<32KiB) preserves exact keys, cowEmptyInlineValue, and logicalDelta.
	for _, tc := range []struct {
		count  int
		keyLen int
	}{
		{64, 32},
		{128, 16},
		{2500, 32},
		{2500, 64},
		{2500, 29},
	} {
		muts := makeBenchSecondaryMutations(int64(tc.count*100+tc.keyLen), tc.count, tc.keyLen, 0)
		pc, sc, ok := MeasureCOWPrebuiltBulk(muts)
		if !ok || pc == 0 || sc == 0 {
			t.Fatalf("MeasureCOWPrebuiltBulk(%d,%d) failed", tc.count, tc.keyLen)
		}
		pb := BuildCOWPrebuiltBulk(muts, pc)
		if pb == nil {
			t.Fatalf("BuildCOWPrebuiltBulk(%d,%d) returned nil", tc.count, tc.keyLen)
		}
		if len(pb.entries) != tc.count {
			t.Fatalf("len=%d want %d", len(pb.entries), tc.count)
		}
		wantBytes := int64(tc.count * tc.keyLen)
		if pb.logicalDelta.overflow || pb.logicalDelta.bytes != wantBytes {
			t.Fatalf("logicalDelta=(%d,%v) want (%d,false)", pb.logicalDelta.bytes, pb.logicalDelta.overflow, wantBytes)
		}
		for i, m := range muts {
			de := pb.entries[i]
			if de.key != string(m.Key) {
				t.Fatalf("[%d] key=%q want %q", i, de.key, string(m.Key))
			}
			if de.value != cowEmptyInlineValue {
				t.Fatalf("[%d] value mismatch", i)
			}
		}
		if pb.minKey != string(muts[0].Key) || pb.maxKey != string(muts[len(muts)-1].Key) {
			t.Fatalf("min/max mismatch")
		}
	}
}

func w7MergeAssertOracle(t *testing.T, label string, tailRuns []cowBulkRun, pb *COWPrebuiltBulk) {
	t.Helper()
	wantMap := make(map[string]cowValue)
	total := 0
	for _, r := range tailRuns {
		total += len(r.entries)
		for _, e := range r.entries {
			wantMap[e.key] = e.value
		}
	}
	total += len(pb.entries)
	for _, e := range pb.entries {
		wantMap[e.key] = e.value
	}
	got := cowBulkMergePrebuiltDisjoint(tailRuns, pb, total)
	wantKeys := make([]string, 0, len(wantMap))
	for k := range wantMap {
		wantKeys = append(wantKeys, k)
	}
	slices.Sort(wantKeys)
	if len(got) != len(wantKeys) {
		t.Fatalf("%s: len(got)=%d want %d", label, len(got), len(wantKeys))
	}
	for i, k := range wantKeys {
		if got[i].key != k || got[i].value != wantMap[k] {
			t.Fatalf("%s: [%d] got=(%q,%q) want=(%q,%q)", label, i, got[i].key, got[i].value, k, wantMap[k])
		}
	}
}

func TestW7MergePartialDisjointPrefixSuffixAndTombstones(t *testing.T) {
	makeEntries := func(keys []string, runIdx int, tombstoneMod int) []cowDeltaEntry {
		slices.Sort(keys)
		keys = slices.Compact(keys)
		out := make([]cowDeltaEntry, len(keys))
		for i, k := range keys {
			flags := byte(node.FlagInline)
			var val []byte
			if tombstoneMod > 0 && (i+runIdx)%tombstoneMod == 0 {
				flags = byte(node.FlagTombstone)
			} else {
				val = []byte(fmt.Sprintf("v-r%d-%d", runIdx, i))
			}
			out[i] = cowDeltaEntry{
				key: k,
				value: cowEncodeValue(COWMutation{
					Key:   []byte(k),
					Value: val,
					Flags: flags,
				}),
			}
		}
		return out
	}

	t.Run("PartialDisjointHeadAndTailWithTombstones", func(t *testing.T) {
		// Run 0: completely disjoint early run
		// Run 1: partial disjoint leading prefix + overlap middle (with live values)
		// Run 2: overlap middle (tombstones shadowing run 1)
		// Run 3: overlap middle (live values resurrecting tombstones) + partial disjoint suffix
		// Run 4 (prebuilt): completely disjoint late run
		r0 := makeEntries([]string{"a000", "a001", "a002", "a003"}, 0, 0)
		r1 := makeEntries([]string{"b000", "b001", "b002", "m001", "m002", "m003", "m004"}, 1, 0)
		r2 := makeEntries([]string{"m001", "m002", "m005", "m006"}, 2, 1) // all tombstones
		r3 := makeEntries([]string{"m002", "m004", "m006", "x001", "x002", "x003"}, 3, 2)
		r4 := makeEntries([]string{"z000", "z001", "z002"}, 4, 0)

		tail := []cowBulkRun{
			{entries: r0, minKey: r0[0].key, maxKey: r0[len(r0)-1].key},
			{entries: r1, minKey: r1[0].key, maxKey: r1[len(r1)-1].key},
			{entries: r2, minKey: r2[0].key, maxKey: r2[len(r2)-1].key},
			{entries: r3, minKey: r3[0].key, maxKey: r3[len(r3)-1].key},
		}
		pb := &COWPrebuiltBulk{entries: r4, minKey: r4[0].key, maxKey: r4[len(r4)-1].key}
		w7MergeAssertOracle(t, "partial-head-tail-tombstones", tail, pb)
	})

	t.Run("SharedPrefix8BAnd16BTieBreaking", func(t *testing.T) {
		// Keys sharing 8-byte, 16-byte, and 24-byte prefixes (matching age_1
		// secondary index keys with identical age prefix and differing docIDs).
		rng := rand.New(rand.NewSource(20261214))
		buckets := []string{
			"idx0001_age00025_",
			"idx0001_age00025_doc0000_",
			"idx0001_age00026_",
			"idx0001_age00026_doc0000_",
		}
		for _, numRuns := range []int{2, 3, 4, 6, 8, 9, 12} {
			for trial := 0; trial < 15; trial++ {
				tail := make([]cowBulkRun, numRuns-1)
				for r := 0; r < numRuns-1; r++ {
					n := 1 + rng.Intn(80)
					keys := make([]string, n)
					for i := 0; i < n; i++ {
						b := buckets[rng.Intn(len(buckets))]
						keys[i] = fmt.Sprintf("%s%08d", b, rng.Intn(120))
					}
					ents := makeEntries(keys, r, 3)
					tail[r] = cowBulkRun{entries: ents, minKey: ents[0].key, maxKey: ents[len(ents)-1].key}
				}
				pbKeys := make([]string, 1+rng.Intn(80))
				for i := range pbKeys {
					b := buckets[rng.Intn(len(buckets))]
					pbKeys[i] = fmt.Sprintf("%s%08d", b, 200+rng.Intn(120))
				}
				pbEnts := makeEntries(pbKeys, numRuns-1, 4)
				pb := &COWPrebuiltBulk{entries: pbEnts, minKey: pbEnts[0].key, maxKey: pbEnts[len(pbEnts)-1].key}
				w7MergeAssertOracle(t, fmt.Sprintf("tie-runs=%d-trial=%d", numRuns, trial), tail, pb)
			}
		}
	})

	t.Run("PartialOverlapSlidingWindowProperty", func(t *testing.T) {
		// Simulate 2..16 concurrent producers with staggered overlapping windows
		// (exercising prefix trimming, suffix trimming, 1/2/3/4/8/K-way merges,
		// and bursts exceeding cowMergePrefBatch=32).
		rng := rand.New(rand.NewSource(90210))
		for _, numRuns := range []int{2, 3, 4, 5, 7, 8, 9, 12} {
			for trial := 0; trial < 10; trial++ {
				perm := rng.Perm(numRuns)
				allRuns := make([][]cowDeltaEntry, numRuns)
				for r := 0; r < numRuns; r++ {
					windowStart := perm[r] * 40
					n := 1 + rng.Intn(100)
					keys := make([]string, n)
					for i := 0; i < n; i++ {
						keys[i] = fmt.Sprintf("w-%06d", windowStart+rng.Intn(90))
					}
					allRuns[r] = makeEntries(keys, r, 5)
				}
				tail := make([]cowBulkRun, numRuns-1)
				for r := 0; r < numRuns-1; r++ {
					ents := allRuns[r]
					tail[r] = cowBulkRun{entries: ents, minKey: ents[0].key, maxKey: ents[len(ents)-1].key}
				}
				last := allRuns[numRuns-1]
				pb := &COWPrebuiltBulk{entries: last, minKey: last[0].key, maxKey: last[len(last)-1].key}
				w7MergeAssertOracle(t, fmt.Sprintf("window-runs=%d-trial=%d", numRuns, trial), tail, pb)
			}
		}
	})
}
