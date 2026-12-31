package memtable

import (
	"fmt"
	"sort"
	"sync"
	"testing"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func w39MakeRun(entries []cowDeltaEntry, rawInline bool) cowBulkRun {
	minKey := entries[0].key
	maxKey := entries[len(entries)-1].key
	return cowBulkRun{
		minKey:       minKey,
		maxKey:       maxKey,
		entries:      entries,
		bloom:        cowBulkBloomBuildEntries(entries),
		sharedPrefix: cowSharedPrefixU16(minKey, maxKey),
		rawInline:    rawInline,
	}
}

func w39NaiveLookup(
	private *btree.Map[string, cowValue],
	oldRuns []cowBulkRun,
	probeLimit int,
	probeActive [cowBulkMaxRuns]bool,
	checkPrivate bool,
	key []byte,
) cowBulkPrevHit {
	ks := string(key)
	for r := probeLimit - 1; r >= 0; r-- {
		if !probeActive[r] {
			continue
		}
		for _, e := range oldRuns[r].entries {
			if e.key == ks {
				return cowBulkPrevHit{val: e.value, raw: oldRuns[r].rawInline, hasPrev: true}
			}
		}
	}
	if checkPrivate && private != nil {
		if tv, ok := private.Get(ks); ok {
			return cowBulkPrevHit{val: tv, raw: false, hasPrev: true}
		}
	}
	return cowBulkPrevHit{}
}

func w39ParallelRunner(tasks, _ int, fn func(int)) {
	var wg sync.WaitGroup
	wg.Add(tasks)
	for t := 0; t < tasks; t++ {
		go func(id int) {
			defer wg.Done()
			fn(id)
		}(t)
	}
	wg.Wait()
}

func TestCowBulkLookupOlderPrevBloomAndCursorParity(t *testing.T) {
	// Build a populated private btree with keys both shadowed by older runs and
	// private-only.
	private := btree.NewMap[string, cowValue](16)
	privateMaxKey := ""
	for i := 0; i < 600; i += 3 {
		k := fmt.Sprintf("acct/%06d", i)
		v := cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte(fmt.Sprintf("priv-%06d", i)), Flags: node.FlagInline})
		private.Set(k, v)
		privateMaxKey = k
	}
	// Also add a key before "acct/" and after "acct/".
	private.Set("0000/pre", cowEncodeValue(COWMutation{Key: []byte("0000/pre"), Value: []byte("pre"), Flags: node.FlagInline}))
	private.Set("zzzz/post", cowEncodeValue(COWMutation{Key: []byte("zzzz/post"), Value: []byte("post"), Flags: node.FlagInline}))
	privateMaxKey = "zzzz/post"

	// Run 0: disjoint strictly smaller range.
	var r0 []cowDeltaEntry
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("0000/k%03d", i)
		r0 = append(r0, cowDeltaEntry{key: k, value: cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte("r0"), Flags: node.FlagInline})})
	}
	// Run 1: shared prefix "acct/", encoded cowValue, includes tombstones.
	var r1 []cowDeltaEntry
	for i := 0; i < 600; i += 4 {
		k := fmt.Sprintf("acct/%06d", i)
		var v cowValue
		if i%12 == 0 {
			v = cowEncodeValue(COWMutation{Key: []byte(k), Flags: node.FlagTombstone})
		} else {
			v = cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte(fmt.Sprintf("r1-%06d", i)), Flags: node.FlagInline})
		}
		r1 = append(r1, cowDeltaEntry{key: k, value: v})
	}
	// Run 2: shared prefix "acct/", rawInline=true, overlapping subset of r1.
	var r2 []cowDeltaEntry
	for i := 10; i < 590; i += 5 {
		k := fmt.Sprintf("acct/%06d", i)
		r2 = append(r2, cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("raw-%06d", i))})
	}
	// Run 3: disjoint strictly greater range.
	var r3 []cowDeltaEntry
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("zzzz/k%03d", i)
		r3 = append(r3, cowDeltaEntry{key: k, value: cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte("r3"), Flags: node.FlagInline})})
	}

	oldRuns := []cowBulkRun{
		w39MakeRun(r0, false),
		w39MakeRun(r1, false),
		w39MakeRun(r2, true),
		w39MakeRun(r3, false),
	}
	if oldRuns[1].sharedPrefix < 5 || oldRuns[2].sharedPrefix < 5 {
		t.Fatalf("expected sharedPrefix >= 5 on acct runs, got r1=%d r2=%d", oldRuns[1].sharedPrefix, oldRuns[2].sharedPrefix)
	}
	if oldRuns[1].bloom.empty() || oldRuns[2].bloom.empty() {
		t.Fatal("expected non-empty Bloom filters on acct runs")
	}

	// Build sorted query keys >= cowBulkParallelMinEntries hitting every regime:
	// before r0, inside r0, between r0 and acct/, inside acct/ (hits, misses,
	// tombstones, rawInline, private-only), and inside/after r3.
	var keySet = make(map[string]struct{})
	keySet["0000/a_before"] = struct{}{}
	keySet["0000/k000"] = struct{}{}
	keySet["0000/k019"] = struct{}{}
	keySet["0000/pre"] = struct{}{}
	keySet["0001/gap"] = struct{}{}
	for i := 0; i < max(cowBulkParallelMinEntries, 1100); i++ {
		keySet[fmt.Sprintf("acct/%06d", i)] = struct{}{}
	}
	keySet["mid/between"] = struct{}{}
	keySet["zzzz/k005"] = struct{}{}
	keySet["zzzz/post"] = struct{}{}
	keySet["zzzz/z_after"] = struct{}{}

	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	entries := make([]COWMutation, len(keys))
	newEntries := make([]cowDeltaEntry, len(keys))
	for i, k := range keys {
		m := COWMutation{Key: []byte(k), Value: []byte(fmt.Sprintf("new-%06d", i)), Flags: node.FlagInline}
		entries[i] = m
		newEntries[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
	}

	var probeActive [cowBulkMaxRuns]bool
	for r := range oldRuns {
		probeActive[r] = true
	}

	// Compute naive oracle.
	wantHits := make([]cowBulkPrevHit, len(entries))
	wantAdded := 0
	var wantDelta cowLogicalDelta
	for i, m := range entries {
		h := w39NaiveLookup(private, oldRuns, len(oldRuns), probeActive, true, m.Key)
		wantHits[i] = h
		if !h.hasPrev {
			wantAdded++
		}
		wantDelta.replaceWithRaw(len(m.Key), newEntries[i].value, false, true, h.val, h.raw, h.hasPrev)
	}

	// 1. Parallel path with outHits != nil.
	gotHits := make([]cowBulkPrevHit, len(entries))
	_, _, ok := cowBulkLookupOlderPrevParallel(
		private, privateMaxKey, true, oldRuns, len(oldRuns), probeActive, true,
		entries, newEntries, false, gotHits, w39ParallelRunner,
	)
	if !ok {
		t.Fatalf("expected cowBulkLookupOlderPrevParallel to run for n=%d", len(entries))
	}
	for i := range wantHits {
		if gotHits[i] != wantHits[i] {
			t.Fatalf("parallel outHits[%d] key=%q: got=%+v want=%+v", i, entries[i].Key, gotHits[i], wantHits[i])
		}
	}

	// 2. Parallel path with outHits == nil (exact added + logicalDelta).
	gotAdded, gotDelta, ok := cowBulkLookupOlderPrevParallel(
		private, privateMaxKey, true, oldRuns, len(oldRuns), probeActive, true,
		entries, newEntries, false, nil, w39ParallelRunner,
	)
	if !ok {
		t.Fatal("expected cowBulkLookupOlderPrevParallel (delta) to run")
	}
	if gotAdded != wantAdded || gotDelta != wantDelta {
		t.Fatalf("parallel delta: got=(added=%d delta=%+v) want=(added=%d delta=%+v)", gotAdded, gotDelta, wantAdded, wantDelta)
	}

	// 3. Serial path via cowBulkBuildAppendParallel (runParallel == nil).
	oldWrap := &cowBulkRuns{
		runs:   oldRuns,
		minKey: oldRuns[0].minKey,
		maxKey: oldRuns[len(oldRuns)-1].maxKey,
	}
	_, serAdded, serDelta, _ := cowBulkBuildAppendParallel(
		private, privateMaxKey, true, oldWrap, entries,
		cowBulkAppendPlan{mergeStart: len(oldRuns), outRuns: len(oldRuns) + 1},
		0, false, nil, nil,
	)
	if serAdded != wantAdded || serDelta != wantDelta {
		t.Fatalf("serial delta: got=(added=%d delta=%+v) want=(added=%d delta=%+v)", serAdded, serDelta, wantAdded, wantDelta)
	}
}

func TestCowBulkLookupOlderPrevSharedPrefixBoundary(t *testing.T) {
	// Shared prefix is "prefix/item/00" (14 bytes).
	// Include keys shorter than sharedPrefix, keys diverging inside sharedPrefix,
	// == minKey, interior hits/misses, == maxKey, and > maxKey.
	var runEntries []cowDeltaEntry
	for i := 10; i < 90; i += 2 {
		k := fmt.Sprintf("prefix/item/00%02d", i)
		runEntries = append(runEntries, cowDeltaEntry{
			key:   k,
			value: cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte(fmt.Sprintf("v%02d", i)), Flags: node.FlagInline}),
		})
	}
	run := w39MakeRun(runEntries, false)
	if run.sharedPrefix < 14 {
		t.Fatalf("expected sharedPrefix >= 14, got %d", run.sharedPrefix)
	}
	oldRuns := []cowBulkRun{run}

	// Pad with enough ascending keys >= cowBulkParallelMinEntries while keeping
	// all boundary probes in the sorted slice.
	keySet := map[string]struct{}{
		"a":                {}, // shorter than sharedPrefix, < minKey
		"prefix/":          {}, // shorter than sharedPrefix, < minKey
		"prefix/item/0":    {}, // shorter than sharedPrefix, < minKey
		"prefix/item/0009": {}, // == len, < minKey
		"prefix/item/0010": {}, // == minKey (HIT)
		"prefix/item/0011": {}, // interior miss
		"prefix/item/0050": {}, // interior hit
		"prefix/item/0088": {}, // == maxKey (HIT)
		"prefix/item/0089": {}, // > maxKey
		"prefix/item/0100": {}, // diverges in sharedPrefix, > maxKey
		"z":                {}, // shorter than sharedPrefix, > maxKey
	}
	for i := 0; i < cowBulkParallelMinEntries; i++ {
		keySet[fmt.Sprintf("prefix/item/0010/pad/%06d", i)] = struct{}{}
	}
	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	entries := make([]COWMutation, len(keys))
	newEntries := make([]cowDeltaEntry, len(keys))
	for i, k := range keys {
		m := COWMutation{Key: []byte(k), Value: []byte("n"), Flags: node.FlagInline}
		entries[i] = m
		newEntries[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
	}
	var probeActive [cowBulkMaxRuns]bool
	probeActive[0] = true

	gotHits := make([]cowBulkPrevHit, len(entries))
	_, _, ok := cowBulkLookupOlderPrevParallel(
		nil, "", false, oldRuns, 1, probeActive, false,
		entries, newEntries, false, gotHits, w39ParallelRunner,
	)
	if !ok {
		t.Fatal("expected parallel boundary test to execute")
	}
	wantAdded := 0
	var wantDelta cowLogicalDelta
	for i, m := range entries {
		want := w39NaiveLookup(nil, oldRuns, 1, probeActive, false, m.Key)
		if gotHits[i] != want {
			t.Fatalf("boundary key=%q: got=%+v want=%+v", m.Key, gotHits[i], want)
		}
		if !want.hasPrev {
			wantAdded++
		}
		wantDelta.replaceWithRaw(len(m.Key), newEntries[i].value, false, true, want.val, want.raw, want.hasPrev)
	}

	oldWrap := &cowBulkRuns{runs: oldRuns, minKey: run.minKey, maxKey: run.maxKey}
	serAdded, serDelta := func() (int, cowLogicalDelta) {
		emptyPriv := btree.NewMap[string, cowValue](16)
		_, a, d, _ := cowBulkBuildAppendParallel(
			emptyPriv, "", false, oldWrap, entries,
			cowBulkAppendPlan{mergeStart: len(oldRuns), outRuns: len(oldRuns) + 1},
			0, false, nil, nil,
		)
		return a, d
	}()
	if serAdded != wantAdded || serDelta != wantDelta {
		t.Fatalf("serial boundary delta: got=(added=%d delta=%+v) want=(added=%d delta=%+v)", serAdded, serDelta, wantAdded, wantDelta)
	}
}
