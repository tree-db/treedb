package memtable

import (
	"fmt"
	"sort"
	"sync"
	"testing"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func w36DecodeEntry(rawInline bool, e cowDeltaEntry) COWRecord {
	if rawInline {
		return cowRawInlineRecord(e.key, e.value)
	}
	return e.value.record(e.key)
}

func w36MakeKey(i int) string {
	return fmt.Sprintf("k-%06d", i)
}

func w36EncodeInline(v string) cowValue {
	return cowEncodeValue(COWMutation{Value: []byte(v), Flags: node.FlagInline})
}

func w36EncodeTombstone() cowValue {
	return cowEncodeValue(COWMutation{Flags: node.FlagTombstone})
}

func w36SeedTree(t *testing.T, w *COWWriter, n int) (*COWRoot, map[string]COWRecord) {
	t.Helper()
	want := make(map[string]COWRecord, n)
	muts := make([]COWMutation, n)
	for i := 0; i < n; i++ {
		k := w36MakeKey(i * 2) // even keys: 0, 2, 4, ... leave gaps for inserts
		v := fmt.Sprintf("seed-%06d", i)
		muts[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		want[k] = COWRecord{Key: k, Value: v, Flags: node.FlagInline}
	}
	prep, err := w.Prepare(muts, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("seed Prepare: %v", err)
	}
	root := prep.Publish()
	return root, want
}

func w36VerifyRootParity(t *testing.T, label string, root *COWRoot, want map[string]COWRecord, probeKeys []string) {
	t.Helper()
	for _, k := range probeKeys {
		wantRec, wantOK := want[k]
		gotRec, gotOK := root.Get([]byte(k))
		if gotOK != wantOK {
			t.Fatalf("%s: Get(%q) ok=%v, want %v (got=%+v want=%+v)", label, k, gotOK, wantOK, gotRec, wantRec)
		}
		if gotOK && (gotRec.Key != wantRec.Key || gotRec.Value != wantRec.Value || gotRec.Flags != wantRec.Flags || gotRec.Ptr != wantRec.Ptr || gotRec.Revision != wantRec.Revision) {
			t.Fatalf("%s: Get(%q)=%+v, want %+v", label, k, gotRec, wantRec)
		}
	}
	cur, err := root.Cursor(nil, nil)
	if err != nil {
		t.Fatalf("%s: Cursor: %v", label, err)
	}
	defer cur.Close()
	seen := 0
	var prevKey string
	if err := cur.ForEach(func(rec COWRecord) error {
		if seen > 0 && rec.Key <= prevKey {
			return fmt.Errorf("cursor out of order: %q <= %q", rec.Key, prevKey)
		}
		prevKey = rec.Key
		wantRec, ok := want[rec.Key]
		if !ok {
			return fmt.Errorf("unexpected cursor key %q=%+v", rec.Key, rec)
		}
		if rec.Value != wantRec.Value || rec.Flags != wantRec.Flags || rec.Ptr != wantRec.Ptr || rec.Revision != wantRec.Revision {
			return fmt.Errorf("cursor mismatch for %q: got=%+v want=%+v", rec.Key, rec, wantRec)
		}
		seen++
		return nil
	}); err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	if seen != len(want) {
		t.Fatalf("%s: cursor seen=%d, want %d", label, seen, len(want))
	}
}

func TestW36COWSortedFlushPrecedenceParity(t *testing.T) {
	t.Run("multi_layer_gt1_and_len1_and_empty", func(t *testing.T) {
		b, err := NewCOWBudget(DefaultCOWLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		w, err := NewCOWWriter(b)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()

		const seedCount = 600
		seedRoot, seedWant := w36SeedTree(t, w, seedCount)
		defer func() {
			ret := seedRoot.Release()
			ret.Drain()
		}()

		want := make(map[string]COWRecord, len(seedWant)+256)
		for k, v := range seedWant {
			want[k] = v
		}
		addedKeys := make(map[string]struct{})
		track := func(rawInline bool, e cowDeltaEntry) {
			if _, inSeed := seedWant[e.key]; !inSeed {
				addedKeys[e.key] = struct{}{}
			}
			want[e.key] = w36DecodeEntry(rawInline, e)
		}

		// bulk run 0 (rawInline=false, len=80): mix of overlapping even keys,
		// brand-new odd keys, empty inline value, and tombstones.
		run0 := make([]cowDeltaEntry, 80)
		for i := 0; i < 80; i++ {
			k := w36MakeKey(i * 5) // hits both even and odd keys
			var val cowValue
			switch {
			case i%13 == 0:
				val = w36EncodeTombstone()
			case i%17 == 0:
				val = w36EncodeInline("")
			default:
				val = w36EncodeInline(fmt.Sprintf("bulk0-%03d", i))
			}
			run0[i] = cowDeltaEntry{key: k, value: val}
			track(false, run0[i])
		}

		// bulk run 1 (rawInline=true, len=80): shadows portions of run0 and seed,
		// includes empty raw inline payload and brand-new keys past max seed key.
		run1 := make([]cowDeltaEntry, 80)
		for i := 0; i < 80; i++ {
			var idx int
			if i < 40 {
				idx = i * 10 // overlaps run0 & seed
			} else {
				idx = seedCount*2 + i*3 // pure right-edge appends past seed max
			}
			k := w36MakeKey(idx)
			var raw cowValue
			if i == 0 || i == 45 {
				raw = "" // empty rawInline payload -> cowEmptyInlineValue
			} else {
				raw = cowValue(fmt.Sprintf("bulk1-raw-%03d", i))
			}
			run1[i] = cowDeltaEntry{key: k, value: raw}
			track(true, run1[i])
		}

		// bulk run 2 (rawInline=true, len=1): len < 2 fallback.
		run2 := []cowDeltaEntry{{key: w36MakeKey(50), value: cowValue("bulk2-single-raw")}}
		track(true, run2[0])

		// bulk run 3 (rawInline=false, len=1): len < 2 fallback (tombstone).
		run3 := []cowDeltaEntry{{key: w36MakeKey(60), value: w36EncodeTombstone()}}
		track(false, run3[0])

		// bulk run 4 (rawInline=true, len=0): empty run fallback.
		var run4 []cowDeltaEntry

		bulk := &cowBulkRuns{
			runs: []cowBulkRun{
				{minKey: run0[0].key, maxKey: run0[len(run0)-1].key, entries: run0, rawInline: false},
				{minKey: run1[0].key, maxKey: run1[len(run1)-1].key, entries: run1, rawInline: true},
				{minKey: run2[0].key, maxKey: run2[0].key, entries: run2, rawInline: true},
				{minKey: run3[0].key, maxKey: run3[0].key, entries: run3, rawInline: false},
				{entries: run4, rawInline: true},
			},
			count:  len(run0) + len(run1) + len(run2) + len(run3),
			minKey: run0[0].key,
			maxKey: run1[len(run1)-1].key,
		}
		bulk.refs.Store(1)

		// l1 chunk 0 (len=16): shadows run0, run1, run2 (revives key 60? no, key 50 -> l1),
		// includes tombstones shadowing live bulk/seed values.
		ch0 := make([]cowDeltaEntry, 16)
		l1Indices := []int{0, 10, 20, 30, 40, 50, 65, 80, 100, 120, 150, 200, 250, 300, seedCount*2 + 123, seedCount*2 + 500}
		for i, idx := range l1Indices {
			k := w36MakeKey(idx)
			var val cowValue
			if i%4 == 0 {
				val = w36EncodeTombstone()
			} else {
				val = w36EncodeInline(fmt.Sprintf("l1-ch0-%03d", i))
			}
			ch0[i] = cowDeltaEntry{key: k, value: val}
			track(false, ch0[i])
		}
		// l1 chunk 1 (len=1): len < 2 fallback.
		ch1 := []cowDeltaEntry{{key: w36MakeKey(seedCount*2 + 700), value: w36EncodeInline("l1-ch1-single")}}
		track(false, ch1[0])

		l1 := &cowDeltaL1{
			chunks: []cowDeltaChunk{
				{minKey: ch0[0].key, entries: ch0},
				{minKey: ch1[0].key, entries: ch1},
			},
			count:  len(ch0) + len(ch1),
			maxKey: ch1[0].key,
		}
		l1.refs.Store(1)

		// delta (len=12): highest precedence, shadows l1, bulk (incl. run0..run3), and seed.
		deltaIndices := []int{0, 20, 50, 60, 70, 100, 155, 222, 400, 600, seedCount*2 + 123, seedCount*2 + 900}
		delta := make([]cowDeltaEntry, len(deltaIndices))
		for i, idx := range deltaIndices {
			k := w36MakeKey(idx)
			var val cowValue
			if i == 1 || i == 6 || i == 10 {
				val = w36EncodeTombstone()
			} else if i == 0 {
				// Revive tombstone from l1 chunk 0.
				val = w36EncodeInline("delta-revived-0")
			} else {
				val = w36EncodeInline(fmt.Sprintf("delta-%03d", i))
			}
			delta[i] = cowDeltaEntry{key: k, value: val}
			track(false, delta[i])
		}

		// Reference per-key Set flush on a cloned tree to compare AllocationCharge and parity.
		refTree := w.private.ForkImmutable()
		for i := range bulk.runs {
			rawInline := bulk.runs[i].rawInline
			for _, de := range bulk.runs[i].entries {
				if rawInline {
					refTree.Set(de.key, cowEncodeRawInlineValue(de.value))
				} else {
					refTree.Set(de.key, de.value)
				}
			}
		}
		for _, ch := range l1.chunks {
			for _, de := range ch.entries {
				refTree.Set(de.key, de.value)
			}
		}
		for _, de := range delta {
			refTree.Set(de.key, de.value)
		}
		// Apply same flush mutation (a Remove on an existing key) to reference tree.
		removeKey := w36MakeKey(4)
		refTree.Delete(removeKey)
		refTree = refTree.SealOwned()
		refNodes := refTree.AllocationCharge()

		w.mu.Lock()
		w.bulk = bulk
		w.l1 = l1
		w.delta = delta
		w.deltaAdded = len(addedKeys)
		w.hasTombstones = true
		if n := w.private.Len() + w.deltaAdded; n > w.maxEntries {
			w.maxEntries = n
		}
		w.mu.Unlock()

		// Concurrent reader over pre-flush seedRoot while Prepare+Publish runs.
		stopReader := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			probe := []string{w36MakeKey(0), w36MakeKey(50), w36MakeKey(60), w36MakeKey(100), w36MakeKey(seedCount*2 - 2)}
			for {
				select {
				case <-stopReader:
					return
				default:
					for _, k := range probe {
						rec, ok := seedRoot.Get([]byte(k))
						if !ok || rec.Value != seedWant[k].Value {
							t.Errorf("concurrent seedRoot.Get(%q)=(%+v,%v), want %q", k, rec, ok, seedWant[k].Value)
							return
						}
					}
				}
			}
		}()

		// Trigger front-layer flush path via a Remove mutation.
		prep, err := w.Prepare([]COWMutation{{Key: []byte(removeKey), Remove: true}}, COWPrepareOptions{})
		if err != nil {
			close(stopReader)
			wg.Wait()
			t.Fatalf("flush Prepare: %v", err)
		}
		flushed := prep.Publish()
		close(stopReader)
		wg.Wait()
		defer func() {
			ret := flushed.Release()
			ret.Drain()
		}()

		if flushed.bulk != nil || flushed.l1 != nil || len(flushed.delta) != 0 {
			t.Fatalf("expected all front layers flushed; got bulk=%v l1=%v deltaLen=%d", flushed.bulk != nil, flushed.l1 != nil, len(flushed.delta))
		}
		delete(want, removeKey)

		probeKeys := make([]string, 0, len(want)+4)
		for k := range want {
			probeKeys = append(probeKeys, k)
		}
		probeKeys = append(probeKeys, removeKey, w36MakeKey(1), w36MakeKey(seedCount*2+9999))
		sort.Strings(probeKeys)

		w36VerifyRootParity(t, "flushed", flushed, want, probeKeys)
		w36VerifyRootParity(t, "seed_immutable", seedRoot, seedWant, []string{w36MakeKey(0), w36MakeKey(4), w36MakeKey(50), w36MakeKey(60), w36MakeKey(seedCount*2 - 2)})

		// Verify SetSortedBytes node allocation charge is <= per-key Set reference.
		gotNodes := flushed.tree.AllocationCharge()
		if gotNodes > refNodes {
			t.Fatalf("sorted flush AllocationCharge=%d exceeded per-key Set reference=%d", gotNodes, refNodes)
		}
		if flushed.tree.Len() != refTree.Len() {
			t.Fatalf("flushed tree Len=%d != refTree Len=%d", flushed.tree.Len(), refTree.Len())
		}
		t.Logf("W36 sorted flush nodes=%d vs per-key Set nodes=%d (delta=%d bytes)", gotNodes, refNodes, int64(gotNodes)-int64(refNodes))
	})

	t.Run("single_entry_delta_fallback", func(t *testing.T) {
		b, err := NewCOWBudget(DefaultCOWLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		w, err := NewCOWWriter(b)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()

		seedRoot, want := w36SeedTree(t, w, 128)
		defer func() {
			ret := seedRoot.Release()
			ret.Drain()
		}()

		singleKey := w36MakeKey(7)
		singleVal := "delta-single-entry"
		w.mu.Lock()
		w.delta = []cowDeltaEntry{{key: singleKey, value: w36EncodeInline(singleVal)}}
		w.deltaAdded = 1
		if n := w.private.Len() + 1; n > w.maxEntries {
			w.maxEntries = n
		}
		w.mu.Unlock()
		want[singleKey] = COWRecord{Key: singleKey, Value: singleVal, Flags: node.FlagInline}

		removeKey := w36MakeKey(2)
		prep, err := w.Prepare([]COWMutation{{Key: []byte(removeKey), Remove: true}}, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("flush Prepare: %v", err)
		}
		flushed := prep.Publish()
		defer func() {
			ret := flushed.Release()
			ret.Drain()
		}()
		delete(want, removeKey)
		w36VerifyRootParity(t, "single_delta", flushed, want, []string{singleKey, removeKey, w36MakeKey(0)})
	})
}

func TestW36COWSortedFlushBudgetAndCancel(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatal(err)
	}

	var roots []*COWRoot
	want := make(map[string]COWRecord)
	releaseAll := func() {
		for _, r := range roots {
			ret := r.Release()
			ret.Drain()
		}
		roots = nil
	}

	// 1. Seed enough entries so subsequent sorted batches enter cowBulkRuns.
	seedRoot, seedWant := w36SeedTree(t, w, cowBulkMinTreeEntries+32)
	roots = append(roots, seedRoot)
	for k, v := range seedWant {
		want[k] = v
	}

	// 2. Append a rawInline=true prebuilt bulk run (len >= 64).
	bulkRaw := make([]COWMutation, cowBulkMinBatchEntries)
	for i := range bulkRaw {
		k := w36MakeKey(10000 + i*2)
		v := fmt.Sprintf("raw-bulk-%03d", i)
		bulkRaw[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		want[k] = COWRecord{Key: k, Value: v, Flags: node.FlagInline}
	}
	pCharge, _, ok := MeasureCOWPrebuiltBulk(bulkRaw)
	if !ok {
		t.Fatal("MeasureCOWPrebuiltBulk failed for rawInline run")
	}
	pbRaw := BuildCOWPrebuiltBulkOwnedValues(bulkRaw, pCharge, 0)
	if pbRaw == nil || (bytesToStringZeroCopy && !pbRaw.rawInline) {
		t.Fatalf("unexpected prebuilt bulk run: nil=%v rawInline=%v zeroCopy=%v", pbRaw == nil, pbRaw != nil && pbRaw.rawInline, bytesToStringZeroCopy)
	}
	prep, err := w.PrepareNativeProjectedWithOptions(bulkRaw, COWPrepareOptions{
		KnownBrandNewKeys: true,
		PrebuiltBulk:      pbRaw,
	})
	if err != nil {
		t.Fatalf("rawInline bulk Prepare: %v", err)
	}
	rBulk1 := prep.Publish()
	roots = append(roots, rBulk1)

	// 3. Append a rawInline=false bulk run overlapping bulkRaw.
	bulkNorm := make([]COWMutation, cowBulkMinBatchEntries)
	for i := range bulkNorm {
		k := w36MakeKey(10000 + i) // overlaps even keys in bulkRaw + adds odd keys
		v := fmt.Sprintf("norm-bulk-%03d", i)
		bulkNorm[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		want[k] = COWRecord{Key: k, Value: v, Flags: node.FlagInline}
	}
	prep, err = w.Prepare(bulkNorm, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("bulkNorm Prepare: %v", err)
	}
	rBulk2 := prep.Publish()
	roots = append(roots, rBulk2)

	// 4. Add multiple point writes into L0/L1.
	for i := 0; i < cowDeltaL0MaxEntries+8; i++ {
		k := w36MakeKey(10000 + i*3)
		v := fmt.Sprintf("point-%03d", i)
		prep, err = w.Prepare([]COWMutation{{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}}, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("point Prepare(%d): %v", i, err)
		}
		roots = append(roots, prep.Publish())
		want[k] = COWRecord{Key: k, Value: v, Flags: node.FlagInline}
	}

	preFlushRoot := roots[len(roots)-1]
	if preFlushRoot.bulk == nil && preFlushRoot.l1 == nil && len(preFlushRoot.delta) == 0 {
		t.Fatal("expected buffered front layers before flush")
	}

	// 5. Prepare a flushing Remove batch, verify actualNodes <= reserved, then CANCEL.
	removeKey := w36MakeKey(2)
	flushMuts := []COWMutation{{Key: []byte(removeKey), Remove: true}}
	prepCancel, err := w.Prepare(flushMuts, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("flush Prepare (cancel): %v", err)
	}
	if prepCancel.Root().bulk != nil || prepCancel.Root().l1 != nil || len(prepCancel.Root().delta) != 0 {
		t.Fatalf("expected Cancel candidate to have flushed front layers")
	}
	if prepCancel.Charge().Nodes == 0 {
		t.Fatal("expected non-zero reconciled node charge on flush")
	}
	retCancel := prepCancel.Cancel()
	retCancel.Drain()
	if got := b.Stats().ReservedBytes; got != 0 {
		t.Fatalf("ReservedBytes after Cancel = %d, want 0", got)
	}
	w36VerifyRootParity(t, "after_cancel_preFlushRoot", preFlushRoot, want, []string{removeKey, w36MakeKey(10000), w36MakeKey(10003)})

	// 6. Prepare and PUBLISH the flushing batch.
	prepPub, err := w.Prepare(flushMuts, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("flush Prepare (publish): %v", err)
	}
	if prepPub.Root().bulk != nil || prepPub.Root().l1 != nil || len(prepPub.Root().delta) != 0 {
		t.Fatalf("expected Publish root to have flushed front layers")
	}
	flushed := prepPub.Publish()
	roots = append(roots, flushed)
	delete(want, removeKey)
	w36VerifyRootParity(t, "after_publish_flushed", flushed, want, []string{removeKey, w36MakeKey(10000), w36MakeKey(10003), w36MakeKey(10000 + cowBulkMinBatchEntries*2 - 2)})

	// 7. Release all roots, close writer and budget, verify zero leaked accounting.
	releaseAll()
	retClose := w.Close()
	retClose.Drain()
	b.Close()
	stats := b.Stats()
	if stats.ReservedBytes != 0 || stats.HistoryBytes != 0 || stats.RetiredBytes != 0 ||
		stats.TotalBytes != 0 || stats.ExternalBytes != 0 || stats.ExternalLeases != 0 ||
		stats.Views != 0 || stats.Generations != 0 || stats.Sources != 0 {
		t.Fatalf("leaked budget stats after close: %+v", stats)
	}
}

func w36BuildBenchFixture(baseKeys, runKeys int, rawInline bool) (*btree.Map[string, cowValue], []cowDeltaEntry) {
	base := &btree.Map[string, cowValue]{}
	for i := 0; i < baseKeys; i++ {
		base.Set(w36MakeKey(i*2), w36EncodeInline(fmt.Sprintf("base-%06d", i)))
	}
	base = base.SealOwned()
	run := make([]cowDeltaEntry, runKeys)
	for i := 0; i < runKeys; i++ {
		k := w36MakeKey(i*3 + 1)
		if rawInline {
			run[i] = cowDeltaEntry{key: k, value: cowValue(fmt.Sprintf("run-raw-%06d", i))}
		} else {
			run[i] = cowDeltaEntry{key: k, value: w36EncodeInline(fmt.Sprintf("run-%06d", i))}
		}
	}
	return base, run
}

func TestW36COWSortedFlushOverlappingRunsWithinNodeBound(t *testing.T) {
	runScenario := func(t *testing.T, label string, keyFor func(runIdx, i int) int) {
		t.Helper()
		b, err := NewCOWBudget(DefaultCOWLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		w, err := NewCOWWriter(b)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			ret := w.Close()
			ret.Drain()
		}()

		// Seed 2047 even keys -> 64 balanced leaves × 31 items + 63 separators.
		const seedCount = 2047
		seedRoot, seedWant := w36SeedTree(t, w, seedCount)
		defer func() {
			ret := seedRoot.Release()
			ret.Drain()
		}()

		want := make(map[string]COWRecord, seedCount+600)
		for k, v := range seedWant {
			want[k] = v
		}
		addedKeys := make(map[string]struct{})
		track := func(e cowDeltaEntry) {
			if _, inSeed := seedWant[e.key]; !inSeed {
				addedKeys[e.key] = struct{}{}
			}
			want[e.key] = e.value.record(e.key)
		}

		// 7 overlapping tier-0 bulk runs × 64 keys hitting leaves across the tree.
		runs := make([]cowBulkRun, 7)
		var bulkMin, bulkMax string
		totalBulk := 0
		for r := 0; r < len(runs); r++ {
			entries := make([]cowDeltaEntry, 64)
			for i := 0; i < 64; i++ {
				k := w36MakeKey(keyFor(r, i))
				entries[i] = cowDeltaEntry{
					key:   k,
					value: w36EncodeInline(fmt.Sprintf("r%d-%03d", r, i)),
				}
				track(entries[i])
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
			runs[r] = cowBulkRun{
				minKey:  entries[0].key,
				maxKey:  entries[len(entries)-1].key,
				entries: entries,
			}
			if r == 0 || entries[0].key < bulkMin {
				bulkMin = entries[0].key
			}
			if r == 0 || entries[len(entries)-1].key > bulkMax {
				bulkMax = entries[len(entries)-1].key
			}
			totalBulk += len(entries)
		}
		bulk := &cowBulkRuns{
			runs:   runs,
			count:  totalBulk,
			minKey: bulkMin,
			maxKey: bulkMax,
		}
		bulk.refs.Store(1)

		// 4 L1 chunks × 16 keys (64 more overlapping keys across leaves).
		chunks := make([]cowDeltaChunk, 4)
		var l1Max string
		for c := 0; c < len(chunks); c++ {
			entries := make([]cowDeltaEntry, 16)
			for i := 0; i < 16; i++ {
				k := w36MakeKey(keyFor(7+c, c*16+i))
				entries[i] = cowDeltaEntry{
					key:   k,
					value: w36EncodeInline(fmt.Sprintf("l1-%d-%02d", c, i)),
				}
				track(entries[i])
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
			chunks[c] = cowDeltaChunk{minKey: entries[0].key, entries: entries}
			if c == 0 || entries[len(entries)-1].key > l1Max {
				l1Max = entries[len(entries)-1].key
			}
		}
		l1 := &cowDeltaL1{
			chunks: chunks,
			count:  64,
			maxKey: l1Max,
		}
		l1.refs.Store(1)

		// 16 delta keys.
		delta := make([]cowDeltaEntry, 16)
		for i := 0; i < 16; i++ {
			k := w36MakeKey(keyFor(11, i*4))
			delta[i] = cowDeltaEntry{
				key:   k,
				value: w36EncodeInline(fmt.Sprintf("d-%02d", i)),
			}
			track(delta[i])
		}
		sort.Slice(delta, func(i, j int) bool { return delta[i].key < delta[j].key })

		w.mu.Lock()
		w.bulk = bulk
		w.l1 = l1
		w.delta = delta
		w.deltaAdded = len(addedKeys)
		if n := w.private.Len() + w.deltaAdded; n > w.maxEntries {
			w.maxEntries = n
		}
		w.mu.Unlock()

		// 2-key unsorted flush triggers non-bulk, non-delta front-layer flush into p.private.
		kHi := w36MakeKey(seedCount*2 + 9001)
		kLo := w36MakeKey(seedCount*2 + 9000)
		flushMuts := []COWMutation{
			{Key: []byte(kHi), Value: []byte("flush-hi"), Flags: node.FlagInline},
			{Key: []byte(kLo), Value: []byte("flush-lo"), Flags: node.FlagInline},
		}
		prep, err := w.Prepare(flushMuts, COWPrepareOptions{})
		if err != nil {
			t.Fatalf("%s: flush Prepare failed (must fit cowNonDeleteNodeBound): %v", label, err)
		}
		flushed := prep.Publish()
		defer func() {
			ret := flushed.Release()
			ret.Drain()
		}()
		if flushed.bulk != nil || flushed.l1 != nil || len(flushed.delta) != 0 {
			t.Fatalf("%s: expected all front layers flushed", label)
		}
		want[kHi] = COWRecord{Key: kHi, Value: "flush-hi", Flags: node.FlagInline}
		want[kLo] = COWRecord{Key: kLo, Value: "flush-lo", Flags: node.FlagInline}

		probes := []string{kLo, kHi, w36MakeKey(0), w36MakeKey(seedCount*2 - 2)}
		for _, de := range delta {
			probes = append(probes, de.key)
		}
		w36VerifyRootParity(t, label, flushed, want, probes)
	}

	// Scenario B: 7 overlapping tier-0 runs + 4 L1 chunks + 16 delta keys across all 64 leaves.
	// With distinct odd keys in each run, every touched leaf grows repeatedly (+1 per run).
	t.Run("overlapping_all_64_leaves", func(t *testing.T) {
		runScenario(t, "overlapping_all_64_leaves", func(runIdx, i int) int {
			// Seed keys are even [0, 4092]. Place 1 unique key per leaf per run.
			// Use odd offsets spaced by 64 plus run-dependent offset in [1..31] odd -> stay inside same leaf?
			// Note: seed leaf size ~31 even keys spans ~62 integer IDs.
			base := (i % 64) * 62
			off := 1 + runIdx*2
			return base + off
		})
	})

	// Scenario C: repeated right-edge appends past max seed key (exercises leaf right-edge
	// fast path and internal right-edge child-split growth).
	t.Run("right_edge_and_internal_growth", func(t *testing.T) {
		runScenario(t, "right_edge_and_internal_growth", func(runIdx, i int) int {
			return 5000 + runIdx*200 + i*2
		})
	})
}

func TestW36COWSortedFlushAllocs(t *testing.T) {
	for _, rawInline := range []bool{false, true} {
		name := "encoded"
		if rawInline {
			name = "rawInline"
		}
		t.Run(name, func(t *testing.T) {
			base, run := w36BuildBenchFixture(2048, 512, rawInline)

			var perKeyNodes, sortedNodes uint64
			perKeyAllocs := testing.AllocsPerRun(20, func() {
				tr := base.ForkImmutable()
				for _, de := range run {
					if rawInline {
						tr.Set(de.key, cowEncodeRawInlineValue(de.value))
					} else {
						tr.Set(de.key, de.value)
					}
				}
				tr = tr.SealOwned()
				perKeyNodes = tr.AllocationCharge()
			})

			sortedAllocs := testing.AllocsPerRun(20, func() {
				tr := base.ForkImmutable()
				btree.SetSortedBytes(
					tr,
					len(run),
					func(k int) []byte { return stringToBytesNoCopy(run[k].key) },
					func(k int) cowValue {
						if rawInline {
							return cowEncodeRawInlineValue(run[k].value)
						}
						return run[k].value
					},
					func(k int) string { return run[k].key },
					nil,
				)
				tr = tr.SealOwned()
				sortedNodes = tr.AllocationCharge()
			})

			t.Logf("rawInline=%v: perKey allocs=%.1f nodes=%d | sorted allocs=%.1f nodes=%d", rawInline, perKeyAllocs, perKeyNodes, sortedAllocs, sortedNodes)
			if bytesToStringZeroCopy && sortedAllocs >= perKeyAllocs {
				t.Fatalf("expected sorted flush allocs (%.1f) < per-key Set allocs (%.1f)", sortedAllocs, perKeyAllocs)
			}
			if sortedNodes > perKeyNodes {
				t.Fatalf("expected sorted flush nodes (%d) <= per-key Set nodes (%d)", sortedNodes, perKeyNodes)
			}
		})
	}
}

func BenchmarkW36COWSortedFlush(b *testing.B) {
	for _, rawInline := range []bool{false, true} {
		mode := "encoded"
		if rawInline {
			mode = "rawInline"
		}
		base, run := w36BuildBenchFixture(2048, 512, rawInline)
		b.Run("PerKeySet/"+mode, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				tr := base.ForkImmutable()
				for _, de := range run {
					if rawInline {
						tr.Set(de.key, cowEncodeRawInlineValue(de.value))
					} else {
						tr.Set(de.key, de.value)
					}
				}
				_ = tr.SealOwned()
			}
		})
		b.Run("SetSortedBytes/"+mode, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				tr := base.ForkImmutable()
				btree.SetSortedBytes(
					tr,
					len(run),
					func(k int) []byte { return stringToBytesNoCopy(run[k].key) },
					func(k int) cowValue {
						if rawInline {
							return cowEncodeRawInlineValue(run[k].value)
						}
						return run[k].value
					},
					func(k int) string { return run[k].key },
					nil,
				)
				_ = tr.SealOwned()
			}
		})
	}
}
