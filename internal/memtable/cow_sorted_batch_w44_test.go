package memtable

import (
	"fmt"
	"strings"
	"testing"

	"treedb.dev/engine/page"
	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func makeL0TestRoot(delta []cowDeltaEntry, treeEntries []cowDeltaEntry) *COWRoot {
	tree := btree.NewMap[string, cowValue](cowBTreeDegree)
	for _, e := range treeEntries {
		tree.Set(e.key, e.value)
	}
	return &COWRoot{
		tree:          tree.SealOwned(),
		delta:         delta,
		hasTombstones: true,
	}
}

func TestCOWSortedBatchCursorL0SkipParity(t *testing.T) {
	prefixes := []struct {
		name string
		pfx  string
	}{
		{name: "empty", pfx: ""},
		{name: "short-24B", pfx: "tenant/0001/shard-00002/"},
		{name: "long-80B", pfx: strings.Repeat("P", 79) + "/"},
	}

	for _, tc := range prefixes {
		t.Run(tc.name, func(t *testing.T) {
			delta := make([]cowDeltaEntry, 12)
			for i := range delta {
				k := fmt.Sprintf("%s%04d", tc.pfx, i*2+2)
				var m COWMutation
				if i%4 == 2 {
					m = COWMutation{Revision: page.EntryRevision(100 + i), Flags: node.FlagTombstone}
				} else {
					m = COWMutation{Value: []byte(fmt.Sprintf("l0-%d", i)), Revision: page.EntryRevision(100 + i), Flags: node.FlagInline}
				}
				delta[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
			}
			treeEntries := []cowDeltaEntry{
				{key: "!", value: cowEncodeValue(COWMutation{Value: []byte("tree-low"), Flags: node.FlagInline})},
				{key: fmt.Sprintf("%s%04d", tc.pfx, 3), value: cowEncodeValue(COWMutation{Value: []byte("tree-gap"), Flags: node.FlagInline})},
				{key: fmt.Sprintf("%s%04d", tc.pfx, 2), value: cowEncodeValue(COWMutation{Value: []byte("tree-shadowed"), Flags: node.FlagInline})},
				{key: fmt.Sprintf("%s%04d", tc.pfx, 9999), value: cowEncodeValue(COWMutation{Value: []byte("tree-high"), Flags: node.FlagInline})},
			}
			root := makeL0TestRoot(delta, treeEntries)

			var cur COWSortedBatchCursor
			cur.Init(root)
			wantSkip := cowSharedPrefixU16(delta[0].key, delta[len(delta)-1].key)
			if cur.l0Skip != wantSkip {
				t.Fatalf("l0Skip=%d, want %d", cur.l0Skip, wantSkip)
			}

			check := func(label string, key []byte) {
				t.Helper()
				want, wantOK := root.Get(key)
				got, gotOK := cur.LookupRaw(key)
				if gotOK != wantOK || got != want {
					t.Fatalf("%s LookupRaw(%q): got (%+v,%v), want (%+v,%v)", label, key, got, gotOK, want, wantOK)
				}
			}

			// Keys shorter than l0Skip and strictly < delta[0].
			check("empty-key", []byte{})
			check("tree-low", []byte("!"))
			if len(tc.pfx) > 0 {
				check("shorter-1", []byte(tc.pfx[:1]))
				if len(tc.pfx) > 4 {
					check("shorter-mid", []byte(tc.pfx[:len(tc.pfx)/2]))
				}
				check("shorter-pfx", []byte(tc.pfx))
				// Same suffix as delta[0], differing inside the prefix before delta[0].
				fakeLow := "A" + delta[0].key[1:]
				if fakeLow < delta[0].key {
					check("fake-low-prefix", []byte(fakeLow))
					if cur.l0Entered || cur.l0Exhausted {
						t.Fatalf("expected l0Entered=false l0Exhausted=false before delta[0], got entered=%v exhausted=%v", cur.l0Entered, cur.l0Exhausted)
					}
				}
			}
			if tc.pfx != "" {
				check("before-first", []byte(fmt.Sprintf("%s%04d", tc.pfx, 0)))
				if cur.l0Entered || cur.l0Exhausted {
					t.Fatalf("expected l0Entered=false l0Exhausted=false before delta[0], got entered=%v exhausted=%v", cur.l0Entered, cur.l0Exhausted)
				}
			}

			// Sweep through delta hits, duplicates, tombstones, and gaps (including tree gap).
			tombHits := 0
			for i := 0; i < len(delta); i++ {
				check("hit", []byte(delta[i].key))
				if !cur.l0Entered || cur.l0Exhausted {
					t.Fatalf("at delta[%d]: expected l0Entered=true l0Exhausted=false, got entered=%v exhausted=%v", i, cur.l0Entered, cur.l0Exhausted)
				}
				if i == 0 {
					check("dup-first", []byte(delta[i].key))
				}
				if rec, ok := root.Get([]byte(delta[i].key)); ok && rec.Flags&node.FlagTombstone != 0 {
					tombHits++
				}
				gap := fmt.Sprintf("%s%04d", tc.pfx, i*2+3)
				check("gap", []byte(gap))
			}
			if tombHits == 0 {
				t.Fatal("expected at least one tombstone hit in L0 delta")
			}

			// Key strictly past delta[last] sets l0Exhausted=true and l0Pos=len(delta).
			check("tree-high", []byte(fmt.Sprintf("%s%04d", tc.pfx, 9999)))
			if !cur.l0Exhausted || cur.l0Pos != len(delta) {
				t.Fatalf("after delta[last]: expected exhausted=true pos=%d, got exhausted=%v pos=%d", len(delta), cur.l0Exhausted, cur.l0Pos)
			}
			check("past-max", []byte("zzzzzzzzzzzzzzzz"))
		})
	}

	// Single-entry and nil root must reset l0Skip=0 and l0Entered=false.
	singleRoot := makeL0TestRoot([]cowDeltaEntry{
		{key: "only/key/0001", value: cowEncodeValue(COWMutation{Value: []byte("v"), Flags: node.FlagInline})},
	}, nil)
	var cur COWSortedBatchCursor
	cur.Init(singleRoot)
	if cur.l0Skip != 0 || cur.l0Entered {
		t.Fatalf("single-entry root: got l0Skip=%d l0Entered=%v, want 0/false", cur.l0Skip, cur.l0Entered)
	}
	if rec, ok := cur.LookupRaw([]byte("only/key/0000")); ok || rec != (COWRecord{}) {
		t.Fatalf("single-entry miss before: got (%+v,%v)", rec, ok)
	}
	if cur.l0Entered || cur.l0Exhausted {
		t.Fatalf("single-entry before: got entered=%v exhausted=%v", cur.l0Entered, cur.l0Exhausted)
	}
	if rec, ok := cur.LookupRaw([]byte("only/key/0001")); !ok || rec.Value != "v" {
		t.Fatalf("single-entry hit: got (%+v,%v)", rec, ok)
	}
	if !cur.l0Entered || cur.l0Exhausted {
		t.Fatalf("single-entry hit state: got entered=%v exhausted=%v", cur.l0Entered, cur.l0Exhausted)
	}
	if rec, ok := cur.LookupRaw([]byte("only/key/0002")); ok || rec != (COWRecord{}) {
		t.Fatalf("single-entry miss after: got (%+v,%v)", rec, ok)
	}
	if !cur.l0Exhausted || cur.l0Pos != 1 {
		t.Fatalf("single-entry after state: got exhausted=%v pos=%d", cur.l0Exhausted, cur.l0Pos)
	}
	cur.Init(nil)
	if cur.l0Skip != 0 || cur.l0Entered || cur.l0Exhausted || cur.l0Pos != 0 {
		t.Fatalf("nil root state not cleared: skip=%d entered=%v exhausted=%v pos=%d", cur.l0Skip, cur.l0Entered, cur.l0Exhausted, cur.l0Pos)
	}
}

func TestCOWSortedBatchCursorL0OutOfOrderReset(t *testing.T) {
	pfx := "shared-l0-prefix/"
	delta := make([]cowDeltaEntry, 8)
	for i := range delta {
		k := fmt.Sprintf("%s%04d", pfx, (i+1)*10)
		delta[i] = cowDeltaEntry{
			key:   k,
			value: cowEncodeValue(COWMutation{Value: []byte(fmt.Sprintf("v-%d", i)), Flags: node.FlagInline}),
		}
	}
	root := makeL0TestRoot(delta, []cowDeltaEntry{
		{key: "shared-l0-prefix/0001", value: cowEncodeValue(COWMutation{Value: []byte("tree-before"), Flags: node.FlagInline})},
	})

	var cur COWSortedBatchCursor
	cur.Init(root)
	wantSkip := cowSharedPrefixU16(delta[0].key, delta[len(delta)-1].key)
	if cur.l0Skip != wantSkip || cur.l0Skip == 0 {
		t.Fatalf("unexpected l0Skip=%d want=%d", cur.l0Skip, wantSkip)
	}

	// Exhaust L0 forward.
	if rec, ok := cur.LookupRaw([]byte(delta[0].key)); !ok || rec.Value != "v-0" {
		t.Fatalf("delta[0] hit failed: (%+v,%v)", rec, ok)
	}
	if _, ok := cur.LookupRaw([]byte(pfx + "9999")); ok {
		t.Fatal("expected miss past delta[last]")
	}
	if !cur.l0Exhausted || !cur.l0Entered || cur.l0Pos != len(delta) {
		t.Fatalf("expected exhausted=true entered=true pos=%d, got exhausted=%v entered=%v pos=%d", len(delta), cur.l0Exhausted, cur.l0Entered, cur.l0Pos)
	}

	// Out-of-order key < delta[0] clears l0Entered/l0Exhausted/l0Pos and finds tree key.
	if rec, ok := cur.LookupRaw([]byte("shared-l0-prefix/0001")); !ok || rec.Value != "tree-before" {
		t.Fatalf("expected tree-before after out-of-order reset, got (%+v,%v)", rec, ok)
	}
	if cur.l0Entered || cur.l0Exhausted || cur.l0Pos != 0 {
		t.Fatalf("expected cleared L0 cursor state, got entered=%v exhausted=%v pos=%d", cur.l0Entered, cur.l0Exhausted, cur.l0Pos)
	}

	// Exhaust again, then backtrack directly to delta[0].
	if _, ok := cur.LookupRaw([]byte(pfx + "9999")); ok {
		t.Fatal("expected miss past delta[last]")
	}
	if rec, ok := cur.LookupRaw([]byte(delta[0].key)); !ok || rec.Value != "v-0" {
		t.Fatalf("expected delta[0] hit after backtrack from exhausted, got (%+v,%v)", rec, ok)
	}
	if cur.l0Exhausted || !cur.l0Entered || cur.l0Pos != 0 {
		t.Fatalf("unexpected state after delta[0] backtrack: exhausted=%v entered=%v pos=%d", cur.l0Exhausted, cur.l0Entered, cur.l0Pos)
	}

	// Advance to middle, then backtrack to earlier L0 key.
	if rec, ok := cur.LookupRaw([]byte(delta[5].key)); !ok || rec.Value != "v-5" {
		t.Fatalf("expected delta[5] hit, got (%+v,%v)", rec, ok)
	}
	if cur.l0Pos != 5 {
		t.Fatalf("expected l0Pos=5, got %d", cur.l0Pos)
	}
	if rec, ok := cur.LookupRaw([]byte(delta[2].key)); !ok || rec.Value != "v-2" {
		t.Fatalf("expected delta[2] hit after mid backtrack, got (%+v,%v)", rec, ok)
	}
	if cur.l0Pos != 2 || !cur.l0Entered || cur.l0Exhausted {
		t.Fatalf("unexpected state after delta[2] backtrack: pos=%d entered=%v exhausted=%v", cur.l0Pos, cur.l0Entered, cur.l0Exhausted)
	}

	// Reset clears layer state while keeping l0Skip.
	cur.Reset()
	if cur.l0Entered || cur.l0Exhausted || cur.l0Pos != 0 || cur.l0Skip != wantSkip {
		t.Fatalf("after Reset: entered=%v exhausted=%v pos=%d skip=%d (want skip=%d)", cur.l0Entered, cur.l0Exhausted, cur.l0Pos, cur.l0Skip, wantSkip)
	}
}

func TestCOWSortedBatchCursorL0TruncatedRevalidation(t *testing.T) {
	longPfx := strings.Repeat("X", 80) + "/"
	makeLong := func(n int) string { return fmt.Sprintf("%s%04d", longPfx, n) }

	delta := make([]cowDeltaEntry, 8)
	for i := range delta {
		k := makeLong(i * 2)
		var m COWMutation
		if i == 3 {
			m = COWMutation{Revision: page.EntryRevision(200 + i), Flags: node.FlagTombstone}
		} else {
			m = COWMutation{Value: []byte(fmt.Sprintf("l0-%d", i)), Revision: page.EntryRevision(200 + i), Flags: node.FlagInline}
		}
		delta[i] = cowDeltaEntry{key: k, value: cowEncodeValue(m)}
	}
	// Put a tree entry between delta[0] and delta[1] and one strictly before delta[0].
	same64Low := strings.Repeat("X", 64) + "A" + strings.Repeat("X", 15) + "/0000"
	root := makeL0TestRoot(delta, []cowDeltaEntry{
		{key: same64Low, value: cowEncodeValue(COWMutation{Value: []byte("tree-same64-low"), Flags: node.FlagInline})},
		{key: makeLong(1), value: cowEncodeValue(COWMutation{Value: []byte("tree-gap-1"), Flags: node.FlagInline})},
	})

	var cur COWSortedBatchCursor
	cur.Init(root)
	if int(cur.l0Skip) < 80 {
		t.Fatalf("expected l0Skip >= 80 for long shared prefix, got %d", cur.l0Skip)
	}

	check := func(label string, key string) {
		t.Helper()
		want, wantOK := root.Get([]byte(key))
		got, gotOK := cur.LookupRaw([]byte(key))
		if gotOK != wantOK || got != want {
			t.Fatalf("%s LookupRaw(%q): got (%+v,%v), want (%+v,%v)", label, key, got, gotOK, want, wantOK)
		}
	}

	// Case A: Exhaust L0 with a >64B key, then backtrack with a >64B same-64B-prefix
	// key to delta[0]; must clear l0Exhausted and match root.Get.
	check("exhaust", makeLong(999))
	if !cur.l0Exhausted || cur.l0Pos != len(delta) {
		t.Fatalf("expected exhausted after long high key, got exhausted=%v pos=%d", cur.l0Exhausted, cur.l0Pos)
	}
	check("back-to-0", makeLong(0))
	if cur.l0Exhausted || !cur.l0Entered || cur.l0Pos != 0 {
		t.Fatalf("expected l0Exhausted=false l0Entered=true l0Pos=0, got exhausted=%v entered=%v pos=%d", cur.l0Exhausted, cur.l0Entered, cur.l0Pos)
	}

	// Case B: From l0Pos==0, l0Entered==true, prevTruncated==true, query a >64B key
	// sharing the first 64B prefix, differing at byte 64 ('A' < 'X'), and sharing
	// the exact suffix of delta[0]. Must NOT false-hit delta[0] via l0Skip!
	check("same64-low-matching-suffix", same64Low)
	if cur.l0Entered || cur.l0Exhausted {
		t.Fatalf("expected l0Entered=false l0Exhausted=false on same64Low, got entered=%v exhausted=%v", cur.l0Entered, cur.l0Exhausted)
	}

	// Case C: Advance to middle (l0Pos > 0), then backtrack with same-64B-prefix key
	// to delta[0] and to tombstone delta[3].
	check("mid-hit-5", makeLong(10))
	if cur.l0Pos != 5 {
		t.Fatalf("expected l0Pos=5, got %d", cur.l0Pos)
	}
	check("mid-back-0", makeLong(0))
	if cur.l0Pos != 0 || !cur.l0Entered {
		t.Fatalf("expected l0Pos=0 l0Entered=true, got pos=%d entered=%v", cur.l0Pos, cur.l0Entered)
	}
	check("tombstone-3", makeLong(6))
	if rec, ok := cur.LookupRaw([]byte(makeLong(6))); !ok || rec.Flags&node.FlagTombstone == 0 {
		t.Fatalf("expected tombstone at delta[3], got (%+v,%v)", rec, ok)
	}

	// Case D: Reset back to delta[0] (l0Pos==0, l0Entered==true, prevTruncated==true),
	// then query a 64B prefix (<= cowSortedBatchPrevBufSize); must clear l0Entered.
	check("back-to-0-before-short", makeLong(0))
	check("short-64b-prefix", longPfx[:64])
	if cur.l0Entered || cur.l0Exhausted {
		t.Fatalf("expected l0Entered=false l0Exhausted=false on short 64B prefix, got entered=%v exhausted=%v", cur.l0Entered, cur.l0Exhausted)
	}

	// Case E: Forward to gap, delta[last], and past max.
	check("gap-1", makeLong(1))
	check("last", makeLong(14))
	check("after-last", makeLong(15))
	if !cur.l0Exhausted || cur.l0Pos != len(delta) {
		t.Fatalf("expected exhausted after last, got exhausted=%v pos=%d", cur.l0Exhausted, cur.l0Pos)
	}
}
