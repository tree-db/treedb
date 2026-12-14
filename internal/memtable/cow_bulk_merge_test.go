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
