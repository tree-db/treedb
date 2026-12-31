package collections

import (
	"bytes"
	"reflect"
	"testing"

	"treedb.dev"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestNativeJSONReadCapturedCursorW38_MultiGenPrecedenceTombstonesAndTail(t *testing.T) {
	owner, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileFast, t.TempDir()))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "w38_cap",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w38_cap")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Seed base snapshot documents and checkpoint so they reside in d.baseRoot.
	for _, kv := range []struct{ k, v string }{
		{"k_base", `{"src":"base"}`},
		{"k_del_cap", `{"src":"base"}`},
		{"k_gen0", `{"src":"base"}`},
		{"k_gen2", `{"src":"base"}`},
		{"k_gen4_tail", `{"src":"base"}`},
		{"k_gen5_tail", `{"src":"base"}`},
		{"k_pending", `{"src":"base"}`},
	} {
		if _, err := col.Insert([]byte(kv.k), []byte(kv.v)); err != nil {
			t.Fatalf("Insert(%s): %v", kv.k, err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	b := pendingBoundsNewBudget(t)
	buildRoot := func(muts []memtable.COWMutation) *memtable.COWRoot {
		t.Helper()
		r := pendingBoundsBuildRoot(t, b, muts)
		t.Cleanup(func() {
			ret := r.Release()
			ret.Drain()
		})
		return r
	}
	makeSrc := func(muts []memtable.COWMutation) *nativePendingSource {
		t.Helper()
		r := buildRoot(muts)
		s := &nativePendingSource{root: r}
		if minK, ok := r.MinKey(); ok {
			maxK, _ := r.MaxKey()
			s.minKey = minK
			s.maxKey = maxK
			s.bounds = nativePendingBoundsRange
		} else {
			s.bounds = nativePendingBoundsEmpty
		}
		return s
	}

	// Build 6 non-empty generations (oldest -> newest) plus an empty generation in between:
	// gen5 (oldest, tail), gen4 (tail), gen3 (capSrcs[3]), gen2 (capSrcs[2]),
	// empty (skipped), gen1 (capSrcs[1]), gen0 (newest, capSrcs[0]).
	gen5 := makeSrc([]memtable.COWMutation{
		{Key: []byte("k_gen5_tail"), Value: []byte(`{"src":"gen5"}`), Flags: node.FlagInline},
		{Key: []byte("k_gen4_tail"), Value: []byte(`{"src":"gen5_shadowed"}`), Flags: node.FlagInline},
	})
	gen4 := makeSrc([]memtable.COWMutation{
		{Key: []byte("k_gen4_tail"), Value: []byte(`{"src":"gen4"}`), Flags: node.FlagInline},
		{Key: []byte("k_gen2"), Value: []byte(`{"src":"gen4_shadowed"}`), Flags: node.FlagInline},
	})
	gen3 := makeSrc([]memtable.COWMutation{
		{Key: []byte("k_del_cap"), Flags: node.FlagTombstone}, // tombstone in captured gen3
		{Key: []byte("k_gen2"), Value: []byte(`{"src":"gen3_shadowed"}`), Flags: node.FlagInline},
	})
	gen2 := makeSrc([]memtable.COWMutation{
		{Key: []byte("k_gen2"), Value: []byte(`{"src":"gen2"}`), Flags: node.FlagInline},
		{Key: []byte("k_gen0"), Value: []byte(`{"src":"gen2_shadowed"}`), Flags: node.FlagInline},
	})
	genEmpty := &nativePendingSource{root: nil, bounds: nativePendingBoundsEmpty}
	gen1 := makeSrc([]memtable.COWMutation{
		{Key: []byte("z_only"), Value: []byte(`{"src":"gen1_z"}`), Flags: node.FlagInline},
	})
	gen0 := makeSrc([]memtable.COWMutation{
		{Key: []byte("k_gen0"), Value: []byte(`{"src":"gen0"}`), Flags: node.FlagInline},
		{Key: []byte("k_pending"), Value: []byte(`{"src":"gen0_shadowed"}`), Flags: node.FlagInline},
	})

	// Chain oldest -> newest into nativePendingSources.
	list := &nativePendingSources{source: gen5}
	list = &nativePendingSources{source: gen4, older: list}
	list = &nativePendingSources{source: gen3, older: list}
	list = &nativePendingSources{source: gen2, older: list}
	list = &nativePendingSources{source: genEmpty, older: list}
	list = &nativePendingSources{source: gen1, older: list}
	list = &nativePendingSources{source: gen0, older: list}

	// Build a newer d.pending root shadowing k_pending.
	pending := buildRoot([]memtable.COWMutation{
		{Key: []byte("k_pending"), Value: []byte(`{"src":"pending"}`), Flags: node.FlagInline},
	})

	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("OpenCollectionReadView: %v", err)
	}
	defer func() { _ = view.Close() }()
	if view.nativeRead == nil {
		t.Fatal("expected nativeRead != nil")
	}

	var sub nativeSortedBatchSubReader
	if err := view.nativeRead.initSortedBatchSubReader(&sub); err != nil {
		t.Fatalf("initSortedBatchSubReader: %v", err)
	}
	defer func() { _ = sub.release() }()

	d := sub.child.domain.domain
	savedPending := d.pending
	savedCaptured := d.captured
	d.pending = pending
	d.captured = list
	defer func() {
		d.pending = savedPending
		d.captured = savedCaptured
	}()

	sortedIDs := [][]byte{
		[]byte("k_base"),
		[]byte("k_del_cap"),
		[]byte("k_gen0"),
		[]byte("k_gen2"),
		[]byte("k_gen4_tail"),
		[]byte("k_gen5_tail"),
		[]byte("k_missing"),
		[]byte("k_pending"),
		[]byte("z_only"),
	}
	want := map[string]string{
		"k_base":      `{"src":"base"}`,
		"k_gen0":      `{"src":"gen0"}`,
		"k_gen2":      `{"src":"gen2"}`,
		"k_gen4_tail": `{"src":"gen4"}`,
		"k_gen5_tail": `{"src":"gen5"}`,
		"k_pending":   `{"src":"pending"}`,
		"z_only":      `{"src":"gen1_z"}`,
	}

	runCheck := func(name string, ids [][]byte, useCursor bool) {
		t.Helper()
		seen := make(map[string][]byte, len(ids))
		foundMap := make(map[string]bool, len(ids))
		err := sub.child.visitSortedBatchOnChild(ids, nil, nil, useCursor,
			func(i int, id, doc []byte, fmt DocumentFormat, found bool) error {
				if found {
					seen[string(id)] = append([]byte(nil), doc...)
				}
				foundMap[string(id)] = found
				return nil
			})
		if err != nil {
			t.Fatalf("%s: visitSortedBatchOnChild: %v", name, err)
		}
		for _, rawID := range ids {
			k := string(rawID)
			wantDoc, wantFound := want[k]
			if foundMap[k] != wantFound {
				t.Fatalf("%s: key %q found=%v, want %v", name, k, foundMap[k], wantFound)
			}
			if wantFound && !bytes.Equal(seen[k], []byte(wantDoc)) {
				t.Fatalf("%s: key %q doc=%q, want %q", name, k, seen[k], wantDoc)
			}
		}
	}

	runCheck("sorted_cursor", sortedIDs, true)
	runCheck("sorted_no_cursor", sortedIDs, false)

	// Out-of-order + duplicate keys exercise COWSortedBatchCursor monotonicity reset.
	unsortedDupIDs := [][]byte{
		[]byte("z_only"),
		[]byte("k_gen5_tail"),
		[]byte("k_del_cap"),
		[]byte("k_gen0"),
		[]byte("k_gen0"),
		[]byte("k_base"),
		[]byte("k_gen4_tail"),
		[]byte("k_gen2"),
		[]byte("k_pending"),
		[]byte("z_only"),
	}
	runCheck("unsorted_dup_cursor", unsortedDupIDs, true)

	// Range-bounded key outside all captured sources (a_before / zz_after) skips Init/LookupRaw.
	oobIDs := [][]byte{[]byte("a_before"), []byte("zz_after")}
	oobFound := 0
	if err := sub.child.visitSortedBatchOnChild(oobIDs, nil, nil, true,
		func(i int, id, doc []byte, fmt DocumentFormat, found bool) error {
			if found {
				oobFound++
			}
			return nil
		}); err != nil {
		t.Fatalf("oob visitSortedBatchOnChild: %v", err)
	}
	if oobFound != 0 {
		t.Fatalf("oobFound = %d, want 0", oobFound)
	}
}

func TestTxnStagedTableW38_ResetForPoolDropAndReuseClear(t *testing.T) {
	// 1. dropTable=true (prevOversized=true) returns (nil, nil, nil) without panicking.
	var tbl txnStagedTable
	backing := make([]txnStagedEntry, 8)
	backing[0].keyLen = 42
	tbl.entries = backing
	pe, pb, pa := tbl.resetForPool(true, make([]txnStagedEntry, 0, 4), make([]uint32, 0, 4), make([]byte, 0, 16))
	if pe != nil || pb != nil || pa != nil {
		t.Fatalf("dropTable(prevOversized): got (%v, %v, %v), want all nil", pe, pb, pa)
	}

	// 2. dropTable=true (t.oversized=true) returns (nil, nil, nil).
	tbl2 := txnStagedTable{entries: make([]txnStagedEntry, 4), oversized: true}
	tbl2.entries[0].keyLen = 99
	pe, pb, pa = tbl2.resetForPool(false, nil, nil, nil)
	if pe != nil || pb != nil || pa != nil {
		t.Fatalf("dropTable(t.oversized): got (%v, %v, %v), want all nil", pe, pb, pa)
	}

	// 3. !dropTable zeroes every entry in pooledEntries before returning for reuse.
	entries := make([]txnStagedEntry, 4)
	entries[0].keyLen = 11
	entries[3].keyLen = 77
	tbl3 := txnStagedTable{entries: entries}
	pe, _, _ = tbl3.resetForPool(false, nil, nil, nil)
	if len(pe) != 0 || cap(pe) != 4 {
		t.Fatalf("reuse pooledEntries len=%d cap=%d, want 0/4", len(pe), cap(pe))
	}
	full := pe[:cap(pe)]
	for i := range full {
		if !reflect.DeepEqual(full[i], txnStagedEntry{}) {
			t.Fatalf("reused pooledEntries[%d] not zeroed: %+v", i, full[i])
		}
	}
}
