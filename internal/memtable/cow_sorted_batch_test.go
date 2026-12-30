package memtable

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func TestCOWDeltaGallopAdvanceSkip(t *testing.T) {
	sizes := []int{0, 1, 2, 3, 7, 16, 63, 64, 513}
	prefixes := []string{
		"",
		"p4__/",
		"shared-prefix-16/",
		strings.Repeat("L", 72) + "/",
	}
	for _, pfx := range prefixes {
		for _, n := range sizes {
			entries := make([]cowDeltaEntry, n)
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("%s%06d", pfx, i*2+2)
				entries[i] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
			}
			skips := []int{0, 4, 8, 16, 64}
			if len(pfx) > 0 && len(pfx) <= 64 {
				skips = append(skips, len(pfx))
			}
			for _, skip := range skips {
				if skip > len(pfx) {
					continue
				}
				// Verify lower-bound parity against linear scan from startIdx.
				starts := []int{0}
				if n > 2 {
					starts = append(starts, 1, n/2, n-1, n)
				}
				for _, start := range starts {
					probes := []string{"", fmt.Sprintf("%s%06d", pfx, 0)}
					for i := 0; i < n; i += 1 + n/16 {
						probes = append(probes,
							fmt.Sprintf("%s%06d", pfx, i*2+1),
							fmt.Sprintf("%s%06d", pfx, i*2+2),
							fmt.Sprintf("%s%06d", pfx, i*2+3),
						)
					}
					if n > 0 {
						probes = append(probes, entries[n-1].key, entries[n-1].key+"z")
					}
					for _, p := range probes {
						pb := []byte(p)
						if skip > 0 && len(pb) >= skip && !strings.HasPrefix(p, pfx[:skip]) {
							continue
						}
						wantIdx := n
						wantOK := false
						for j := start; j < n; j++ {
							c := cowKeyCompare(entries[j].key, pb)
							if c >= 0 {
								wantIdx = j
								wantOK = c == 0
								break
							}
						}
						gotIdx, gotOK := cowDeltaAdvanceFindSkip(entries, start, pb, skip)
						if gotIdx != wantIdx || gotOK != wantOK {
							t.Fatalf("pfx=%q n=%d skip=%d start=%d probe=%q: got (%d,%v), want (%d,%v)",
								pfx, n, skip, start, p, gotIdx, gotOK, wantIdx, wantOK)
						}
					}
				}
			}
		}
	}

	// Verify L1 advanceGet across multiple chunks including inter-chunk gaps.
	l1Entries := make([]cowDeltaEntry, 100)
	for i := range l1Entries {
		l1Entries[i] = cowDeltaEntry{
			key:   fmt.Sprintf("l1/%06d", i*4+4),
			value: cowEncodeValue(COWMutation{Value: []byte(fmt.Sprintf("v-%d", i)), Flags: node.FlagInline}),
		}
	}
	var chunks []cowDeltaChunk
	for i := 0; i < len(l1Entries); i += cowDeltaChunkMax {
		end := i + cowDeltaChunkMax
		if end > len(l1Entries) {
			end = len(l1Entries)
		}
		slice := l1Entries[i:end]
		chunks = append(chunks, cowDeltaChunk{minKey: slice[0].key, entries: slice})
	}
	l1 := &cowDeltaL1{
		chunks: chunks,
		count:  len(l1Entries),
		maxKey: l1Entries[len(l1Entries)-1].key,
	}
	l1.setSharedPrefix(cowSharedPrefixU16(chunks[0].minKey, l1.maxKey))

	ci, ei, exhausted := 0, 0, false
	for probe := 0; probe <= 420; probe++ {
		k := []byte(fmt.Sprintf("l1/%06d", probe))
		wantE, wantOK := l1.get(k)
		if exhausted {
			if wantOK {
				t.Fatalf("l1 prematurely exhausted before %q", k)
			}
			continue
		}
		var gotE cowDeltaEntry
		var gotOK bool
		gotE, ci, ei, exhausted, gotOK = l1.advanceGet(ci, ei, k)
		if gotOK != wantOK || (wantOK && (gotE.key != wantE.key || gotE.value != wantE.value)) {
			t.Fatalf("l1 advanceGet %q: got (%q,%v), want (%q,%v)", k, gotE.key, gotOK, wantE.key, wantOK)
		}
	}
	if !exhausted {
		t.Fatal("expected l1 to be exhausted after probing past maxKey")
	}
}

func makeTestMultiLayerCOWRoot(t *testing.T) (*COWRoot, []string) {
	t.Helper()
	pfx := "doc/tenant-0001/"
	keySet := make(map[string]struct{}, 4096)
	addKey := func(k string) {
		keySet[k] = struct{}{}
	}

	// Base B-tree: 1,600 keys (mix of FlagInline, ValuePtr, and Revision).
	tree := btree.NewMap[string, cowValue](cowBTreeDegree)
	for i := 0; i < 1600; i++ {
		k := fmt.Sprintf("%s%06d", pfx, i*4)
		addKey(k)
		m := COWMutation{
			Key:      []byte(k),
			Value:    []byte(fmt.Sprintf("tree-%06d", i)),
			Revision: page.EntryRevision(i + 1),
			Flags:    node.FlagInline,
		}
		if i%5 == 0 {
			m.Value = nil
			m.Ptr = page.ValuePtr{FileID: 7, Offset: uint64(i * 128), Length: 64}
			m.Flags = node.FlagPointer
		}
		tree.Set(k, cowEncodeValue(m))
	}
	tree = tree.SealOwned()

	// Multiple bulk runs:
	// - run 0: disjoint low range, rawInline=true, bloom enabled
	// - run 1: overlapping middle range, rawInline=false (with ValuePtr), bloom enabled
	// - run 2: overlapping middle range (overrides run 1), rawInline=true, bloom disabled
	// - run 3: disjoint high range, rawInline=false, bloom enabled
	buildRun := func(entries []cowDeltaEntry, tier uint8, rawInline, withBloom bool) cowBulkRun {
		r := cowBulkRun{
			minKey:       entries[0].key,
			maxKey:       entries[len(entries)-1].key,
			entries:      entries,
			sharedPrefix: cowSharedPrefixU16(entries[0].key, entries[len(entries)-1].key),
			tier:         tier,
			rawInline:    rawInline,
		}
		if withBloom {
			r.bloom = cowBulkBloomBuildEntries(entries)
		}
		return r
	}

	run0Entries := make([]cowDeltaEntry, 128)
	for i := range run0Entries {
		k := fmt.Sprintf("%s%06d", pfx, i*4+1)
		addKey(k)
		run0Entries[i] = cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("r0-%d", i))}
	}
	run1Entries := make([]cowDeltaEntry, 400)
	for i := range run1Entries {
		k := fmt.Sprintf("%s%06d", pfx, (200+i*2)*4)
		addKey(k)
		m := COWMutation{
			Key:      []byte(k),
			Value:    []byte(fmt.Sprintf("r1-%d", i)),
			Revision: page.EntryRevision(2000 + i),
			Flags:    node.FlagInline,
		}
		if i%4 == 0 {
			m.Value = nil
			m.Ptr = page.ValuePtr{FileID: 9, Offset: uint64(i * 64), Length: 32}
			m.Flags = node.FlagPointer
		}
		run1Entries[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
	}
	run2Entries := make([]cowDeltaEntry, 200)
	for i := range run2Entries {
		// Shadows every other key in run1.
		k := fmt.Sprintf("%s%06d", pfx, (200+i*4)*4)
		addKey(k)
		run2Entries[i] = cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("r2-%d", i))}
	}
	run3Entries := make([]cowDeltaEntry, 150)
	for i := range run3Entries {
		k := fmt.Sprintf("%s%06d", pfx, 7000+i*4)
		addKey(k)
		m := COWMutation{
			Key:      []byte(k),
			Value:    []byte(fmt.Sprintf("r3-%d", i)),
			Revision: page.EntryRevision(5000 + i),
			Flags:    node.FlagInline,
		}
		run3Entries[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
	}
	run4Entries := make([]cowDeltaEntry, 100)
	for i := range run4Entries {
		// Insert tombstones into bulk layer to verify tombstone preservation.
		k := fmt.Sprintf("%s%06d", pfx, (100+i*7)*4)
		addKey(k)
		m := COWMutation{
			Key:      []byte(k),
			Revision: page.EntryRevision(6000 + i),
			Flags:    node.FlagTombstone,
		}
		run4Entries[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
	}

	runs := []cowBulkRun{
		buildRun(run0Entries, 1, true, true),
		buildRun(run1Entries, 1, false, true),
		buildRun(run2Entries, 0, true, false),
		buildRun(run3Entries, 0, false, true),
		buildRun(run4Entries, 0, false, true),
	}
	bulkMin := runs[0].minKey
	bulkMax := runs[0].maxKey
	bulkCount := 0
	for i := range runs {
		bulkCount += len(runs[i].entries)
		if runs[i].minKey < bulkMin {
			bulkMin = runs[i].minKey
		}
		if runs[i].maxKey > bulkMax {
			bulkMax = runs[i].maxKey
		}
	}
	bulk := &cowBulkRuns{
		runs:   runs,
		count:  bulkCount,
		minKey: bulkMin,
		maxKey: bulkMax,
	}

	// L1 chunked delta: overwrites tree + bulk + introduces tombstones and new keys.
	var l1Entries []cowDeltaEntry
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("%s%06d", pfx, (50+i*20)*4)
		addKey(k)
		var m COWMutation
		if i%3 == 0 {
			m = COWMutation{Key: []byte(k), Revision: page.EntryRevision(8000 + i), Flags: node.FlagTombstone}
		} else {
			m = COWMutation{Key: []byte(k), Value: []byte(fmt.Sprintf("l1-%d", i)), Revision: page.EntryRevision(8000 + i), Flags: node.FlagInline}
		}
		l1Entries = append(l1Entries, cowDeltaEntry{key: k, value: cowEncodeValue(m)})
	}
	for i := 0; i < 16; i++ {
		k := fmt.Sprintf("%s%06d", pfx, 7001+i*8)
		addKey(k)
		l1Entries = append(l1Entries, cowDeltaEntry{
			key:   k,
			value: cowEncodeValue(COWMutation{Key: []byte(k), Value: []byte(fmt.Sprintf("l1-new-%d", i)), Flags: node.FlagInline}),
		})
	}
	sort.Slice(l1Entries, func(i, j int) bool { return l1Entries[i].key < l1Entries[j].key })
	var l1Chunks []cowDeltaChunk
	for i := 0; i < len(l1Entries); i += cowDeltaChunkMax {
		end := i + cowDeltaChunkMax
		if end > len(l1Entries) {
			end = len(l1Entries)
		}
		slice := l1Entries[i:end]
		l1Chunks = append(l1Chunks, cowDeltaChunk{minKey: slice[0].key, entries: slice})
	}
	l1 := &cowDeltaL1{
		chunks: l1Chunks,
		count:  len(l1Entries),
		maxKey: l1Entries[len(l1Entries)-1].key,
	}
	l1.setSharedPrefix(cowSharedPrefixU16(l1Chunks[0].minKey, l1.maxKey))

	// L0 delta: highest-precedence overwrites and FlagTombstone deletes.
	l0Entries := []cowDeltaEntry{
		{key: fmt.Sprintf("%s%06d", pfx, 0), value: cowEncodeValue(COWMutation{Value: []byte("l0-0"), Revision: 9001, Flags: node.FlagInline})},
		{key: fmt.Sprintf("%s%06d", pfx, 1), value: cowEncodeValue(COWMutation{Revision: 9002, Flags: node.FlagTombstone})},
		{key: fmt.Sprintf("%s%06d", pfx, 800), value: cowEncodeValue(COWMutation{Value: []byte("l0-shadow-r2"), Revision: 9003, Flags: node.FlagInline})},
		{key: fmt.Sprintf("%s%06d", pfx, 1000), value: cowEncodeValue(COWMutation{Revision: 9004, Flags: node.FlagTombstone})},
		{key: fmt.Sprintf("%s%06d", pfx, 7000), value: cowEncodeValue(COWMutation{Value: []byte("l0-shadow-r3"), Revision: 9005, Flags: node.FlagInline})},
		{key: fmt.Sprintf("%s%06d", pfx, 9999), value: cowEncodeValue(COWMutation{Revision: 9006, Flags: node.FlagTombstone})},
	}

	// Add long keys (>128B) sharing a 140-byte prefix to verify fail-safe
	// out-of-order handling when prevBuf truncates.
	longPfx := strings.Repeat("X", 140) + "/"
	for i := 0; i < 8; i++ {
		lk := fmt.Sprintf("%s%04d", longPfx, i*2)
		addKey(lk)
		l0Entries = append(l0Entries, cowDeltaEntry{
			key:   lk,
			value: cowEncodeValue(COWMutation{Value: []byte(fmt.Sprintf("long-%d", i)), Revision: page.EntryRevision(9100 + i), Flags: node.FlagInline}),
		})
	}
	sort.Slice(l0Entries, func(i, j int) bool { return l0Entries[i].key < l0Entries[j].key })

	root := &COWRoot{
		tree:          tree,
		delta:         l0Entries,
		l1:            l1,
		bulk:          bulk,
		hasTombstones: true,
	}

	for _, e := range l0Entries {
		addKey(e.key)
	}
	allKeys := make([]string, 0, len(keySet))
	for k := range keySet {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)
	return root, allKeys
}

func TestCOWSortedBatchCursorEquivalenceAndZeroAlloc(t *testing.T) {
	// 1. Nil and empty root checks.
	var cur COWSortedBatchCursor
	cur.Init(nil)
	if rec, ok := cur.LookupRaw([]byte("a")); ok || rec != (COWRecord{}) {
		t.Fatalf("nil root LookupRaw hit: (%+v, %v)", rec, ok)
	}
	if rec, ok := cur.Get([]byte("a")); ok || rec != (COWRecord{}) {
		t.Fatalf("nil root Get hit: (%+v, %v)", rec, ok)
	}
	emptyRoot := &COWRoot{tree: btree.NewMap[string, cowValue](cowBTreeDegree).SealOwned()}
	cur.Init(emptyRoot)
	if rec, ok := cur.LookupRaw([]byte("a")); ok || rec != (COWRecord{}) {
		t.Fatalf("empty root LookupRaw hit: (%+v, %v)", rec, ok)
	}

	// 2. Multi-layer COWRoot equivalence across all sequences.
	root, allKeys := makeTestMultiLayerCOWRoot(t)
	check := func(label string, key []byte) {
		want, wantOK := root.Get(key)
		gotRaw, gotRawOK := cur.LookupRaw(key)
		if gotRawOK != wantOK || gotRaw != want {
			t.Fatalf("%s LookupRaw(%q): got (%+v,%v), want (%+v,%v)", label, key, gotRaw, gotRawOK, want, wantOK)
		}
		gotGet, gotGetOK := cur.Get(key)
		if gotGetOK != wantOK || gotGet != want {
			t.Fatalf("%s Get(%q): got (%+v,%v), want (%+v,%v)", label, key, gotGet, gotGetOK, want, wantOK)
		}
	}

	// Explicit tombstone vs absent distinction check.
	cur.Init(root)
	tombKey := []byte("doc/tenant-0001/001000")
	absentKey := []byte("doc/tenant-0001/001001")
	if rec, ok := cur.LookupRaw(tombKey); !ok || rec.Flags&node.FlagTombstone == 0 {
		t.Fatalf("expected tombstone hit for %q, got (%+v, %v)", tombKey, rec, ok)
	}
	if rec, ok := cur.LookupRaw(absentKey); ok || rec != (COWRecord{}) {
		t.Fatalf("expected absent miss for %q, got (%+v, %v)", absentKey, rec, ok)
	}

	// Full sorted sweep including before-min, hits, duplicates, misses, long keys, after-max.
	cur.Init(root)
	var keyBuf []byte
	tombCount := 0
	hitCount := 0
	for _, s := range []string{"", "000", "doc/tenant-0000/"} {
		keyBuf = append(keyBuf[:0], s...)
		check("before", keyBuf)
	}
	for i, k := range allKeys {
		keyBuf = append(keyBuf[:0], k...)
		check("sorted-hit", keyBuf)
		hitCount++
		if rec, _ := cur.LookupRaw(keyBuf); rec.Flags&node.FlagTombstone != 0 {
			tombCount++
		}
		if i%11 == 0 {
			check("sorted-dup", keyBuf)
		}
		// Interleave missing key strictly after k.
		keyBuf = append(keyBuf, '!')
		check("sorted-miss", keyBuf)
	}
	check("after", []byte("zzzzzzzzzzzzzzzz"))
	if tombCount == 0 || hitCount != len(allKeys) {
		t.Fatalf("unexpected counts: hits=%d want=%d tombstones=%d", hitCount, len(allKeys), tombCount)
	}

	// Verify run exhaustion mask fired for low runs when past maxKey.
	if cur.bulkExhausted == 0 {
		t.Fatal("expected at least one bulk run to be marked exhausted after full sorted sweep")
	}

	// Out-of-order reset check: jump back to start, verify exhausted mask resets cleanly
	// and every key matches root.Get.
	check("reset-to-r0", []byte("doc/tenant-0001/000001"))
	if cur.bulkExhausted != 0 {
		t.Fatalf("expected bulkExhausted reset to 0 on out-of-order key, got %#x", cur.bulkExhausted)
	}
	for i := len(allKeys) - 1; i >= 0; i -= 17 {
		keyBuf = append(keyBuf[:0], allKeys[i]...)
		check("reverse", keyBuf)
		keyBuf = append(keyBuf, '!')
		check("reverse-miss", keyBuf)
	}

	// Random zigzag including long keys (>128B shared prefix).
	rng := rand.New(rand.NewSource(2042))
	for step := 0; step < 600; step++ {
		idx := rng.Intn(len(allKeys))
		keyBuf = append(keyBuf[:0], allKeys[idx]...)
		if step%3 == 0 {
			keyBuf = append(keyBuf, '?')
		}
		check("zigzag", keyBuf)
	}

	// Monotone sweep of long keys sharing 140-byte prefix + backtrack to earlier long key.
	longPfx := strings.Repeat("X", 140) + "/"
	cur.Init(root)
	for i := 0; i < 8; i++ {
		check("long-fwd", []byte(fmt.Sprintf("%s%04d", longPfx, i*2)))
		check("long-miss", []byte(fmt.Sprintf("%s%04d", longPfx, i*2+1)))
	}
	check("long-back", []byte(fmt.Sprintf("%s%04d", longPfx, 0)))
	check("long-back-mid", []byte(fmt.Sprintf("%s%04d", longPfx, 6)))

	// 3. Zero heap allocations check on stack cursor Init + LookupRaw + Get.
	if !testRaceEnabled {
		queries := make([][]byte, 0, 256)
		for i := 0; i < len(allKeys) && len(queries) < 256; i += len(allKeys) / 200 {
			queries = append(queries, []byte(allKeys[i]))
		}
		allocs := testing.AllocsPerRun(50, func() {
			var c COWSortedBatchCursor
			c.Init(root)
			for _, q := range queries {
				rec, ok := c.LookupRaw(q)
				if !ok || rec.Key == "" {
					t.Fatalf("unexpected miss for %q", q)
				}
				rec2, ok2 := c.Get(q)
				if !ok2 || rec2.Key != rec.Key {
					t.Fatalf("Get mismatch for %q", q)
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("COWSortedBatchCursor allocated %.2f times/op, want 0", allocs)
		}
	}
}

func TestCOWSortedBatchCursorOrderedFallback(t *testing.T) {
	budget, writer := cowOrderedLifecycleWriter(t)
	t.Cleanup(func() { cowTestClose(writer); budget.Close() })
	muts := []COWMutation{
		cowOrderedLifecycleMutation(t, "a", 10, "1"),
		cowOrderedLifecycleMutation(t, "c", 10, "3"),
		cowOrderedLifecycleMutation(t, "e", 10, "5"),
	}
	absentMut := cowOrderedLifecycleMutation(t, "b", 10, "")
	root := cowTestPublish(t, writer, muts)
	t.Cleanup(func() { cowTestRelease(root) })

	var cur COWSortedBatchCursor
	cur.Init(root)
	// Query actual MVCC-encoded physical keys (hits, absent physical key, and backtrack).
	for _, m := range muts {
		want, wantOK := root.Get(m.Key)
		got, gotOK := cur.LookupRaw(m.Key)
		if !wantOK || !gotOK || got != want || got.Value != string(m.Value) {
			t.Fatalf("ordered hit %q: got (%+v,%v), want (%+v,%v) value=%q", m.Key, got, gotOK, want, wantOK, m.Value)
		}
	}
	for _, k := range [][]byte{nil, absentMut.Key, muts[0].Key} {
		want, wantOK := root.Get(k)
		got, gotOK := cur.LookupRaw(k)
		if gotOK != wantOK || got != want {
			t.Fatalf("ordered %q: got (%+v,%v), want (%+v,%v)", k, got, gotOK, want, wantOK)
		}
	}
	if _, ok := cur.LookupRaw(absentMut.Key); ok {
		t.Fatalf("expected miss for absent physical key %q", absentMut.Key)
	}
	if rec, ok := cur.LookupRaw(muts[0].Key); !ok || rec.Value != string(muts[0].Value) {
		t.Fatalf("expected backtrack hit for %q, got (%+v,%v)", muts[0].Key, rec, ok)
	}
}

func TestCOWSortedBatchCursorRunExhaustion(t *testing.T) {
	// 3 disjoint sorted runs covering [0..99], [100..199], [200..299].
	makeRun := func(start int) cowBulkRun {
		entries := make([]cowDeltaEntry, 64)
		for i := range entries {
			k := fmt.Sprintf("r/%06d", start+i)
			entries[i] = cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("v-%d", start+i))}
		}
		return cowBulkRun{
			minKey:       entries[0].key,
			maxKey:       entries[len(entries)-1].key,
			entries:      entries,
			sharedPrefix: cowSharedPrefixU16(entries[0].key, entries[len(entries)-1].key),
			rawInline:    true,
			bloom:        cowBulkBloomBuildEntries(entries),
		}
	}
	runs := []cowBulkRun{makeRun(0), makeRun(100), makeRun(200)}
	root := &COWRoot{
		bulk: &cowBulkRuns{
			runs:   runs,
			count:  192,
			minKey: runs[0].minKey,
			maxKey: runs[2].maxKey,
		},
	}

	var cur COWSortedBatchCursor
	cur.Init(root)

	// Key before all runs: nothing exhausted.
	if _, ok := cur.LookupRaw([]byte("a")); ok {
		t.Fatal("expected miss before all runs")
	}
	if cur.bulkExhausted != 0 || cur.bulkAllExhausted {
		t.Fatalf("unexpected exhaustion before runs: mask=%#x all=%v", cur.bulkExhausted, cur.bulkAllExhausted)
	}

	// Key in run 1 hits immediately without needing to scan older run 0.
	if rec, ok := cur.LookupRaw([]byte("r/000105")); !ok || rec.Value != "v-105" {
		t.Fatalf("expected run 1 hit, got (%+v, %v)", rec, ok)
	}
	// Miss after run 0 and run 1 (before run 2) must mark runs 0 and 1 exhausted
	// while keeping run 2 active.
	if _, ok := cur.LookupRaw([]byte("r/000199")); ok {
		t.Fatal("expected miss between runs 1 and 2")
	}
	if cur.bulkExhausted&(1<<0|1<<1) != (1<<0 | 1<<1) {
		t.Fatalf("expected runs 0 and 1 exhausted, got mask=%#x", cur.bulkExhausted)
	}
	if cur.bulkExhausted&(1<<2) != 0 {
		t.Fatalf("run 2 must not be exhausted, got mask=%#x", cur.bulkExhausted)
	}

	// Key past all runs: bulkAllExhausted must be set.
	if _, ok := cur.LookupRaw([]byte("r/999999")); ok {
		t.Fatal("expected miss after all runs")
	}
	if !cur.bulkAllExhausted {
		t.Fatal("expected bulkAllExhausted after key past maxKey")
	}

	// Out-of-order backtrack into run 0 must succeed and clear exhaustion.
	if rec, ok := cur.LookupRaw([]byte("r/000010")); !ok || rec.Value != "v-10" {
		t.Fatalf("expected run 0 hit after out-of-order reset, got (%+v, %v)", rec, ok)
	}
	if cur.bulkAllExhausted || cur.bulkExhausted != 0 {
		t.Fatalf("expected exhaustion cleared on reset: mask=%#x all=%v", cur.bulkExhausted, cur.bulkAllExhausted)
	}
}

func TestCOWSortedBatchCursorDeferredBulkRevalidation(t *testing.T) {
	longPfx := strings.Repeat("Z", 80) + "/"
	makeLong := func(n int) string { return fmt.Sprintf("%s%04d", longPfx, n) }

	bulkEntries := make([]cowDeltaEntry, 64)
	for i := range bulkEntries {
		k := makeLong(i * 2)
		bulkEntries[i] = cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("b-%d", i*2))}
	}
	runs := []cowBulkRun{{
		minKey:       bulkEntries[0].key,
		maxKey:       bulkEntries[len(bulkEntries)-1].key,
		entries:      bulkEntries,
		sharedPrefix: cowSharedPrefixU16(bulkEntries[0].key, bulkEntries[len(bulkEntries)-1].key),
		rawInline:    true,
		bloom:        cowBulkBloomBuildEntries(bulkEntries),
	}}
	root := &COWRoot{
		delta: []cowDeltaEntry{
			{key: makeLong(10), value: cowEncodeValue(COWMutation{Value: []byte("l0-10"), Flags: node.FlagInline})},
		},
		bulk: &cowBulkRuns{
			runs:   runs,
			count:  len(bulkEntries),
			minKey: runs[0].minKey,
			maxKey: runs[0].maxKey,
		},
	}

	var cur COWSortedBatchCursor
	cur.Init(root)

	// 1. Lookup past bulk maxKey marks bulkAllExhausted=true and sets prevTruncated=true.
	if _, ok := cur.LookupRaw([]byte(makeLong(999))); ok {
		t.Fatal("expected miss past bulk maxKey")
	}
	if !cur.bulkAllExhausted || cur.bulkNeedRevalMask != 0 {
		t.Fatalf("expected bulkAllExhausted=true bulkNeedRevalMask=0, got all=%v mask=%#x", cur.bulkAllExhausted, cur.bulkNeedRevalMask)
	}

	// 2. Truncated >64B key hitting L0 defers bulk revalidation without touching bulk state.
	rec, ok := cur.LookupRaw([]byte(makeLong(10)))
	if !ok || rec.Value != "l0-10" {
		t.Fatalf("expected L0 hit, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask != 1 || !cur.bulkAllExhausted {
		t.Fatalf("expected deferred bulk revalidation while L0 hit: mask=%#x all=%v", cur.bulkNeedRevalMask, cur.bulkAllExhausted)
	}

	// 3. A subsequent shorter (<=64B) key strictly before bulk.minKey leaves
	//    pending revalidation intact; the next key inside bulk range revalidates
	//    and finds the entry.
	if _, ok := cur.LookupRaw([]byte(longPfx[:64])); ok {
		t.Fatal("expected miss on 64B prefix")
	}
	if cur.bulkNeedRevalMask != 1 || cur.bulkAllExhausted {
		t.Fatalf("expected pending reval preserved and allExhausted cleared when key < bulk.minKey: mask=%#x all=%v", cur.bulkNeedRevalMask, cur.bulkAllExhausted)
	}
	if rec, ok := cur.LookupRaw([]byte(makeLong(40))); !ok || rec.Value != "b-40" {
		t.Fatalf("expected bulk hit b-40, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask != 0 || cur.bulkAllExhausted {
		t.Fatalf("expected bulk revalidated and un-exhausted after hitting bulk: mask=%#x all=%v", cur.bulkNeedRevalMask, cur.bulkAllExhausted)
	}
	if cur.bulkPos[0] == 0 {
		t.Fatal("expected bulkPos[0] advanced")
	}

	// 4. Hit L0 with >64B out-of-order key (defers), then miss L0 with an
	//    earlier >64B bulk key to verify exact revalidation.
	if rec, ok := cur.LookupRaw([]byte(makeLong(10))); !ok || rec.Value != "l0-10" {
		t.Fatalf("expected L0 hit l0-10, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask != 1 || cur.bulkPos[0] == 0 {
		t.Fatalf("expected deferred bulk revalidation leaving bulkPos[0] untouched: mask=%#x pos=%d", cur.bulkNeedRevalMask, cur.bulkPos[0])
	}
	if rec, ok := cur.LookupRaw([]byte(makeLong(12))); !ok || rec.Value != "b-12" {
		t.Fatalf("expected bulk hit b-12 after deferred revalidation, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask != 0 {
		t.Fatalf("expected bulkNeedRevalMask cleared after reaching bulk layer, got %#x", cur.bulkNeedRevalMask)
	}
}

func TestCOWSortedBatchCursorLazyPerRunBulkRevalidation(t *testing.T) {
	longPfx := strings.Repeat("Q", 80) + "/"
	makeLong := func(n int) string { return fmt.Sprintf("%s%04d", longPfx, n) }

	makeRun := func(prefixVal string, start, count int) cowBulkRun {
		entries := make([]cowDeltaEntry, count)
		for i := range entries {
			k := makeLong(start + i*2)
			entries[i] = cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("%s-%d", prefixVal, start+i*2))}
		}
		return cowBulkRun{
			minKey:       entries[0].key,
			maxKey:       entries[len(entries)-1].key,
			entries:      entries,
			sharedPrefix: cowSharedPrefixU16(entries[0].key, entries[len(entries)-1].key),
			rawInline:    true,
			bloom:        cowBulkBloomBuildEntries(entries),
		}
	}

	// 3 overlapping runs: run 0 (oldest), run 1 (middle), run 2 (newest).
	runs := []cowBulkRun{
		makeRun("r0", 0, 64),
		makeRun("r1", 20, 64),
		makeRun("r2", 40, 64),
	}
	root := &COWRoot{
		bulk: &cowBulkRuns{
			runs:   runs,
			count:  192,
			minKey: runs[0].minKey,
			maxKey: runs[2].maxKey,
		},
	}

	var cur COWSortedBatchCursor
	cur.Init(root)

	// Advance all runs forward first.
	if rec, ok := cur.LookupRaw([]byte(makeLong(12))); !ok || rec.Value != "r0-12" {
		t.Fatalf("expected r0-12, got (%+v, %v)", rec, ok)
	}
	if rec, ok := cur.LookupRaw([]byte(makeLong(30))); !ok || rec.Value != "r1-30" {
		t.Fatalf("expected r1-30, got (%+v, %v)", rec, ok)
	}
	if rec, ok := cur.LookupRaw([]byte(makeLong(100))); !ok || rec.Value != "r2-100" {
		t.Fatalf("expected r2-100, got (%+v, %v)", rec, ok)
	}

	// Backtrack with a >64B same-prefix key that hits newest run (run 2):
	// ONLY bit 2 should clear; older run bits 0 and 1 must stay pending!
	if rec, ok := cur.LookupRaw([]byte(makeLong(42))); !ok || rec.Value != "r2-42" {
		t.Fatalf("expected r2-42, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask&(1<<2) != 0 {
		t.Fatalf("expected newest run bit 2 cleared, got mask=%#x", cur.bulkNeedRevalMask)
	}
	if cur.bulkNeedRevalMask&(1<<0|1<<1) != (1<<0 | 1<<1) {
		t.Fatalf("expected older run bits 0 and 1 still pending, got mask=%#x", cur.bulkNeedRevalMask)
	}

	// Lookup in run 1 clears bit 1 while leaving bit 0 pending.
	if rec, ok := cur.LookupRaw([]byte(makeLong(22))); !ok || rec.Value != "r1-22" {
		t.Fatalf("expected r1-22, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask&(1<<1) != 0 || cur.bulkNeedRevalMask&(1<<0) == 0 {
		t.Fatalf("expected bit 1 cleared and bit 0 pending, got mask=%#x", cur.bulkNeedRevalMask)
	}

	// Lookup in run 0 revalidates run 0 and clears bit 0.
	if rec, ok := cur.LookupRaw([]byte(makeLong(4))); !ok || rec.Value != "r0-4" {
		t.Fatalf("expected r0-4, got (%+v, %v)", rec, ok)
	}
	if cur.bulkNeedRevalMask != 0 {
		t.Fatalf("expected all reval bits cleared, got mask=%#x", cur.bulkNeedRevalMask)
	}
}

func makeBenchSortedBatchCOWRoot() (*COWRoot, [][]byte) {
	const totalKeys = 100_000
	pfx := "doc/tenant-0001/"
	makeKey := func(i int) string {
		var buf [24]byte
		copy(buf[:16], pfx)
		binary.BigEndian.PutUint64(buf[16:], uint64(i))
		return string(buf[:])
	}

	// Base B-tree: 60K keys.
	tree := btree.NewMap[string, cowValue](cowBTreeDegree)
	for i := 0; i < 60_000; i++ {
		tree.Set(makeKey(i*2), cowEmptyInlineValue)
	}
	tree = tree.SealOwned()

	// 8 overlapping bulk runs covering 40K additional/overlapping keys.
	const numRuns = 8
	runs := make([]cowBulkRun, numRuns)
	bulkCount := 0
	for r := 0; r < numRuns; r++ {
		const runLen = 5000
		entries := make([]cowDeltaEntry, runLen)
		base := r * 4000
		for i := 0; i < runLen; i++ {
			k := makeKey(base + i*3)
			entries[i] = cowDeltaEntry{key: k, value: cowValue("inline-val")}
		}
		// Deduplicate/sort invariant holds because i*3 is strictly increasing.
		runs[r] = cowBulkRun{
			minKey:       entries[0].key,
			maxKey:       entries[len(entries)-1].key,
			entries:      entries,
			sharedPrefix: cowSharedPrefixU16(entries[0].key, entries[len(entries)-1].key),
			rawInline:    true,
			bloom:        cowBulkBloomBuildEntries(entries),
		}
		bulkCount += runLen
	}
	bulkMin := runs[0].minKey
	bulkMax := runs[0].maxKey
	for i := range runs {
		if runs[i].minKey < bulkMin {
			bulkMin = runs[i].minKey
		}
		if runs[i].maxKey > bulkMax {
			bulkMax = runs[i].maxKey
		}
	}

	// L1: 256 keys across 16 chunks.
	l1Entries := make([]cowDeltaEntry, 256)
	for i := range l1Entries {
		l1Entries[i] = cowDeltaEntry{key: makeKey(i * 400), value: cowEmptyInlineValue}
	}
	var l1Chunks []cowDeltaChunk
	for i := 0; i < len(l1Entries); i += cowDeltaChunkMax {
		s := l1Entries[i : i+cowDeltaChunkMax]
		l1Chunks = append(l1Chunks, cowDeltaChunk{minKey: s[0].key, entries: s})
	}
	l1 := &cowDeltaL1{chunks: l1Chunks, count: len(l1Entries), maxKey: l1Entries[len(l1Entries)-1].key}
	l1.setSharedPrefix(cowSharedPrefixU16(l1Chunks[0].minKey, l1.maxKey))

	// L0: 16 hot delta keys.
	l0Entries := make([]cowDeltaEntry, 16)
	for i := range l0Entries {
		l0Entries[i] = cowDeltaEntry{key: makeKey(i * 6000), value: cowEmptyInlineValue}
	}

	root := &COWRoot{
		tree:  tree,
		delta: l0Entries,
		l1:    l1,
		bulk:  &cowBulkRuns{runs: runs, count: bulkCount, minKey: bulkMin, maxKey: bulkMax},
	}

	// 4096 sorted query keys spanning the entire 100K+ keyspace (mix of hits and misses).
	rng := rand.New(rand.NewSource(2042))
	ids := make([]int, 0, totalKeys)
	for i := 0; i < 4096; i++ {
		ids = append(ids, rng.Intn(120_000))
	}
	sort.Ints(ids)
	// Deduplicate to mirror SQL WHERE id IN (...) sorted unique lookup batches.
	keys := make([][]byte, 0, len(ids))
	for i, id := range ids {
		if i > 0 && id == ids[i-1] {
			continue
		}
		k := makeKey(id)
		keys = append(keys, []byte(k))
	}
	// Ensure we still have >= 4096 keys? Actually 4096 out of 120K has ~68 collisions; top up.
	nextID := 120_001
	for len(keys) < 4096 {
		keys = append(keys, []byte(makeKey(nextID)))
		nextID++
	}
	return root, keys
}

var cowSortedBatchBenchSink int

func BenchmarkCOWSortedBatchLookup(b *testing.B) {
	root, allQueries := makeBenchSortedBatchCOWRoot()
	for _, n := range []int{64, 256, 1024, 4096} {
		// Evenly subsample across the full keyspace so run pruning/galloping reflects real batches.
		queries := make([][]byte, n)
		for i := 0; i < n; i++ {
			queries[i] = allQueries[(i*len(allQueries))/n]
		}
		b.Run(fmt.Sprintf("StatelessGet/N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			hits := 0
			for iter := 0; iter < b.N; iter++ {
				for _, q := range queries {
					if _, ok := root.Get(q); ok {
						hits++
					}
				}
			}
			cowSortedBatchBenchSink = hits
		})
		b.Run(fmt.Sprintf("SortedBatchCursor/N=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			hits := 0
			for iter := 0; iter < b.N; iter++ {
				var cur COWSortedBatchCursor
				cur.Init(root)
				for _, q := range queries {
					if _, ok := cur.LookupRaw(q); ok {
						hits++
					}
				}
			}
			cowSortedBatchBenchSink = hits
		})
	}
}

// makeBenchSortedBatch16OverlappingRuns builds a benchmark-local 16-run
// overlapping Bloom-enabled bulk fixture with sharedPrefix metadata and
// >= 4,096 distinct keys in every probe pool (HitLatest, HitOldest, MissAll),
// leaving cow_bulk_bloom_test.go untouched.
func makeBenchSortedBatch16OverlappingRuns() (bulk *cowBulkRuns, hitLatest, hitOldest, missAll [][]byte) {
	const (
		numRuns  = 16
		perRun   = 6400
		keyspace = 300_000
	)
	rng := rand.New(rand.NewSource(204216))
	runs := make([]cowBulkRun, numRuns)
	seen := make(map[string]int, numRuns*perRun)
	totalCount := 0
	var globalMin, globalMax string

	for r := 0; r < numRuns; r++ {
		keySet := make(map[string]struct{}, perRun)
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
		runs[r] = cowBulkRun{
			minKey:       ents[0].key,
			maxKey:       ents[len(ents)-1].key,
			entries:      ents,
			sharedPrefix: cowSharedPrefixU16(ents[0].key, ents[len(ents)-1].key),
			rawInline:    true,
			bloom:        cowBulkBloomBuildEntries(ents),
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

	latestRunIdx := numRuns - 1
	hitLatest = make([][]byte, 0, perRun)
	hitOldest = make([][]byte, 0, perRun)
	for k, latestRun := range seen {
		if latestRun == latestRunIdx {
			hitLatest = append(hitLatest, []byte(k))
		} else if latestRun == 0 {
			hitOldest = append(hitOldest, []byte(k))
		}
	}
	sortKeys := func(s [][]byte) {
		sort.Slice(s, func(i, j int) bool {
			return string(s[i]) < string(s[j])
		})
	}
	sortKeys(hitLatest)
	sortKeys(hitOldest)

	missAll = make([][]byte, 0, 4096)
	for i := 1; i < keyspace-1 && len(missAll) < 4096; i += 43 {
		k := fmt.Sprintf("acct/%06d", i)
		if _, ok := seen[k]; !ok {
			missAll = append(missAll, []byte(k))
		}
	}
	for i := 1; i < keyspace-1 && len(missAll) < 4096; i++ {
		if i%43 == 1 {
			continue
		}
		k := fmt.Sprintf("acct/%06d", i)
		if _, ok := seen[k]; !ok {
			missAll = append(missAll, []byte(k))
		}
	}
	sortKeys(missAll)
	return bulk, hitLatest, hitOldest, missAll
}

// BenchmarkCOWSortedBatchLookup_16OverlappingRuns measures sorted batch lookup
// across 16 overlapping Bloom-enabled bulk runs (no base cowbtree), split into
// distinct-key newest-run hits (HitLatest), oldest-run hits (HitOldest), and
// in-range misses (MissAll) for all N=64, 256, 1024, 4096 with zero skips.
func BenchmarkCOWSortedBatchLookup_16OverlappingRuns(b *testing.B) {
	bulk, hitLatest, hitOldest, missAll := makeBenchSortedBatch16OverlappingRuns()
	root := &COWRoot{bulk: bulk}
	cases := []struct {
		name string
		pool [][]byte
	}{
		{"HitLatest", hitLatest},
		{"HitOldest", hitOldest},
		{"MissAll", missAll},
	}
	for _, tc := range cases {
		if len(tc.pool) < 4096 {
			b.Fatalf("%s distinct pool has %d keys, want >= 4096", tc.name, len(tc.pool))
		}
		for _, n := range []int{64, 256, 1024, 4096} {
			queries := make([][]byte, n)
			for i := 0; i < n; i++ {
				queries[i] = tc.pool[(i*len(tc.pool))/n]
			}
			b.Run(fmt.Sprintf("%s/StatelessGet/N=%d", tc.name, n), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				hits := 0
				for iter := 0; iter < b.N; iter++ {
					for _, q := range queries {
						if _, ok := root.Get(q); ok {
							hits++
						}
					}
				}
				cowSortedBatchBenchSink = hits
			})
			b.Run(fmt.Sprintf("%s/SortedBatchCursor/N=%d", tc.name, n), func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				hits := 0
				for iter := 0; iter < b.N; iter++ {
					var cur COWSortedBatchCursor
					cur.Init(root)
					for _, q := range queries {
						if _, ok := cur.LookupRaw(q); ok {
							hits++
						}
					}
				}
				cowSortedBatchBenchSink = hits
			})
		}
	}
}

func TestCOWSortedBatchCursorL1LongSharedPrefixBacktrack(t *testing.T) {
	longPfx := strings.Repeat("L", 80) + "/"
	makeLong := func(n int) string { return fmt.Sprintf("%s%04d", longPfx, n) }

	// 64 entries across 4 L1 chunks (16 entries/chunk), all sharing an 81-byte prefix.
	entries := make([]cowDeltaEntry, cowDeltaChunkMax*4)
	for i := range entries {
		k := makeLong(i * 2)
		entries[i] = cowDeltaEntry{
			key:   k,
			value: cowEncodeValue(COWMutation{Value: []byte(fmt.Sprintf("l1-%d", i*2)), Flags: node.FlagInline}),
		}
	}
	var chunks []cowDeltaChunk
	for i := 0; i < len(entries); i += cowDeltaChunkMax {
		end := i + cowDeltaChunkMax
		if end > len(entries) {
			end = len(entries)
		}
		slice := entries[i:end]
		chunks = append(chunks, cowDeltaChunk{minKey: slice[0].key, entries: slice})
	}
	l1 := &cowDeltaL1{
		chunks: chunks,
		count:  len(entries),
		maxKey: entries[len(entries)-1].key,
	}
	l1.setSharedPrefix(cowSharedPrefixU16(chunks[0].minKey, l1.maxKey))

	root := &COWRoot{l1: l1}
	var cur COWSortedBatchCursor
	cur.Init(root)

	check := func(label string, key string) {
		t.Helper()
		kb := []byte(key)
		want, wantOK := root.Get(kb)
		got, gotOK := cur.LookupRaw(kb)
		if gotOK != wantOK || got != want {
			t.Fatalf("%s (%q): got (%+v, %v), want (%+v, %v)", label, key, got, gotOK, want, wantOK)
		}
	}

	// 1. Advance within chunk 0, then backtrack within chunk 0.
	check("chunk0-fwd-mid", makeLong(20))
	check("chunk0-back-start", makeLong(0))
	check("chunk0-back-miss", makeLong(1))

	// 2. Advance across chunks into chunk 2, then backtrack to chunk 1 and chunk 0.
	check("chunk2-fwd", makeLong(80))
	if cur.l1Chunk != 2 {
		t.Fatalf("expected l1Chunk=2, got %d", cur.l1Chunk)
	}
	check("back-to-chunk1", makeLong(44))
	check("back-to-chunk0", makeLong(4))
	check("back-to-chunk0-miss", makeLong(5))

	// 2.5 Gap probe strictly between chunk 1's maxKey (62) and chunk 2's minKey (64):
	//     after chunk 1 advances l1Chunk to 2, a repeated >64B same-prefix gap probe
	//     must keep l1Chunk at 2 (no unnecessary rewind to chunk 0).
	check("chunk1-last-hit", makeLong(62))
	check("chunk1-gap-miss", makeLong(63))
	if cur.l1Chunk != 2 {
		t.Fatalf("expected l1Chunk=2 after gap miss past chunk 1, got %d", cur.l1Chunk)
	}
	check("chunk1-gap-miss-repeat", makeLong(63))
	if cur.l1Chunk != 2 {
		t.Fatalf("expected l1Chunk kept at 2 across inter-chunk gap probe, got %d", cur.l1Chunk)
	}
	// Key equal to chunk 1's maxKey (62) must rewind and hit cleanly.
	check("chunk1-prev-max-hit", makeLong(62))

	// 3. Exhaust L1 past maxKey, then backtrack to chunk 0 and chunk 3.
	check("exhaust-l1", makeLong(9999))
	if !cur.l1Exhausted {
		t.Fatal("expected l1Exhausted=true after probing past l1.maxKey")
	}
	check("after-exhaust-back-chunk0", makeLong(2))
	if cur.l1Exhausted {
		t.Fatal("expected l1Exhausted cleared after backtracking into L1")
	}
	check("after-exhaust-chunk3", makeLong(126))
	check("exhaust-again", makeLong(9999))
	check("shorter-prefix-miss", longPfx[:64])
	check("after-prefix-miss-chunk1", makeLong(36))
}
