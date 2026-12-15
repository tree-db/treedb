package memtable

import (
	"fmt"
	"strconv"
	"testing"

	"treedb.dev/internal/node"
)

func TestCOWPrebuiltBulkOwnedValuesRawInlineParity(t *testing.T) {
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

	// Seed 9 disjoint rawInline bulk runs to trigger tier-0 -> tier-1 compaction
	// while staying rawInline=true, then verify Get, SeekGE, SeekLT, Cursor,
	// ForEach, NextRecord, L0 overwrite, and flush-to-btree normalization.
	want := make(map[string]string)
	var root *COWRoot
	defer func() {
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
	}()

	const batchN = cowBulkMinBatchEntries
	for batchIdx := 0; batchIdx < 9; batchIdx++ {
		muts := make([]COWMutation, batchN)
		for i := 0; i < batchN; i++ {
			id := batchIdx*batchN + i
			k := fmt.Sprintf("k-%06d", id)
			v := fmt.Sprintf("val-%06d-payload", id)
			muts[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
			want[k] = v
		}
		pCharge, _, ok := MeasureCOWPrebuiltBulk(muts)
		if !ok {
			t.Fatalf("MeasureCOWPrebuiltBulk(%d) failed", batchIdx)
		}
		pbOversized := BuildCOWPrebuiltBulkOwnedValues(muts, pCharge, 16<<20)
		if pbOversized == nil || pbOversized.rawInline {
			t.Fatalf("expected oversized ownedBackingBytes to fall back to rawInline=false")
		}
		pb := BuildCOWPrebuiltBulkOwnedValues(muts, pCharge, 0)
		if pb == nil || !pb.rawInline {
			t.Fatalf("expected rawInline=true prebuilt bulk")
		}
		prep, err := w.PrepareNativeProjectedWithOptions(muts, COWPrepareOptions{
			KnownBrandNewKeys: true,
			PrebuiltBulk:      pb,
		})
		if err != nil {
			t.Fatalf("Prepare(%d): %v", batchIdx, err)
		}
		next := prep.Publish()
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
		root = next
	}

	if root.bulk == nil || len(root.bulk.runs) == 0 || !root.bulk.runs[0].rawInline {
		t.Fatalf("expected compacted tier-1 run to stay rawInline=true")
	}

	// Verify Get, SeekGE, SeekLT on compacted rawInline runs.
	for _, k := range []string{"k-000000", "k-000100", fmt.Sprintf("k-%06d", 9*batchN-1)} {
		rec, ok := root.Get([]byte(k))
		if !ok || rec.Value != want[k] || rec.Flags != node.FlagInline {
			t.Fatalf("Get(%q)=(%+v,%v) want %q", k, rec, ok, want[k])
		}
		ge, ok := root.SeekGE([]byte(k), nil)
		if !ok || ge.Key != k || ge.Value != want[k] {
			t.Fatalf("SeekGE(%q)=(%+v,%v) want %q", k, ge, ok, want[k])
		}
	}
	lt, ok := root.SeekLT(nil, []byte("k-000010"))
	if !ok || lt.Key != "k-000009" || lt.Value != want["k-000009"] {
		t.Fatalf("SeekLT=(%+v,%v) want k-000009", lt, ok)
	}

	// Verify Cursor ForEach + NextRecord parity over rawInline runs.
	cur, err := root.Cursor(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	if err := cur.ForEach(func(rec COWRecord) error {
		if want[rec.Key] != rec.Value || rec.Flags != node.FlagInline {
			return fmt.Errorf("ForEach mismatch for %q: got %q flags=%d want %q", rec.Key, rec.Value, rec.Flags, want[rec.Key])
		}
		seen++
		return nil
	}); err != nil {
		cur.Close()
		t.Fatal(err)
	}
	cur.Close()
	if seen != len(want) {
		t.Fatalf("ForEach seen=%d want %d", seen, len(want))
	}

	// Verify L0 point overwrite of a rawInline key updates logical size and reads.
	overKey := "k-000050"
	overVal := "overwritten-l0-value"
	want[overKey] = overVal
	next := cowTestPublish(t, w, []COWMutation{{Key: []byte(overKey), Value: []byte(overVal), Flags: node.FlagInline}})
	ret := root.Release()
	ret.Drain()
	root = next
	if rec, ok := root.Get([]byte(overKey)); !ok || rec.Value != overVal {
		t.Fatalf("post-L0 Get(%q)=(%+v,%v) want %q", overKey, rec, ok, overVal)
	}

	// Force flush of rawInline bulk runs into private B-tree via a small non-bulk delete batch.
	delKey := "k-000051"
	delete(want, delKey)
	next = cowTestPublish(t, w, []COWMutation{{Key: []byte(delKey), Remove: true}})
	ret = root.Release()
	ret.Drain()
	root = next
	if _, ok := root.Get([]byte(delKey)); ok {
		t.Fatalf("expected deleted key %q to be absent", delKey)
	}
	if rec, ok := root.Get([]byte("k-000000")); !ok || rec.Value != want["k-000000"] {
		t.Fatalf("post-btree-flush Get(k-000000)=(%+v,%v) want %q", rec, ok, want["k-000000"])
	}
}

func TestCOWPrebuiltBulkChunkedKeyStringsCliffAndParity(t *testing.T) {
	// 2500 x 15B keys = 37,500B totalKeyBytes:
	//   - perKeyAdmitted = 2500 * cowAllocation(15) = 2500 * 16 = 40,000B
	//   - cowAllocation(37500) = 40,960B > perKeyAdmitted => single keyArena is
	//     ineligible, exercising cowPackChunkedKeyStrings / cowPackChunkedKeysEmptyInline.
	//   - The greedy 32KiB slab hits 2184 * 15 = 32,760B, which falls inside the
	//     32753..32767 (+16 GC header -> 40,960) cliff and must step back to
	//     2183 * 15 = 32,745B (cowAllocation(32745) = 32,768 <= 2183 * 16).
	const n = 2500
	makeEntries := func(withValues bool) ([]COWMutation, []string, []string, uint64) {
		entries := make([]COWMutation, n)
		wantKeys := make([]string, n)
		wantVals := make([]string, n)
		var valBacking []byte
		if withValues {
			valBacking = make([]byte, 0, n*24)
		}
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("k-%05d-%07d", 1, i)
			if len(k) != 15 {
				t.Fatalf("unexpected key len %d for %q", len(k), k)
			}
			wantKeys[i] = k
			var val []byte
			if withValues {
				v := fmt.Sprintf("val-%07d-payload", i)
				wantVals[i] = v
				st := len(valBacking)
				valBacking = append(valBacking, v...)
				val = valBacking[st:len(valBacking):len(valBacking)]
			}
			entries[i] = COWMutation{
				Key:   []byte(k),
				Value: val,
				Flags: node.FlagInline,
			}
		}
		return entries, wantKeys, wantVals, uint64(cap(valBacking))
	}

	verifyPB := func(t *testing.T, label string, pb *COWPrebuiltBulk, entries []COWMutation, wantKeys, wantVals []string, wantRawInline bool) {
		t.Helper()
		if pb == nil {
			t.Fatalf("%s: nil prebuilt bulk", label)
		}
		if pb.rawInline != wantRawInline {
			t.Fatalf("%s: rawInline=%v want %v", label, pb.rawInline, wantRawInline)
		}
		if len(pb.entries) != len(wantKeys) {
			t.Fatalf("%s: len=%d want %d", label, len(pb.entries), len(wantKeys))
		}
		// Mutate caller key buffers in-place to prove zero aliasing of keys.
		for i := range entries {
			for j := range entries[i].Key {
				entries[i].Key[j] ^= 0xff
			}
		}
		for i := range wantKeys {
			de := pb.entries[i]
			if de.key != wantKeys[i] {
				t.Fatalf("%s: key[%d]=%q want %q", label, i, de.key, wantKeys[i])
			}
			if wantRawInline {
				if string(de.value) != wantVals[i] {
					t.Fatalf("%s: raw value[%d]=%q want %q", label, i, de.value, wantVals[i])
				}
			} else if len(wantVals[i]) == 0 {
				if de.value != cowEmptyInlineValue {
					t.Fatalf("%s: empty value[%d]=%q want cowEmptyInlineValue", label, i, de.value)
				}
			} else {
				rec := de.value.record(de.key)
				if rec.Value != wantVals[i] || rec.Flags != node.FlagInline {
					t.Fatalf("%s: value[%d]=(%q,%d) want (%q,%d)", label, i, rec.Value, rec.Flags, wantVals[i], node.FlagInline)
				}
			}
		}
		if pb.minKey != wantKeys[0] || pb.maxKey != wantKeys[len(wantKeys)-1] {
			t.Fatalf("%s: bounds=(%q,%q) want (%q,%q)", label, pb.minKey, pb.maxKey, wantKeys[0], wantKeys[len(wantKeys)-1])
		}
	}

	t.Run("owned_values_chunked_keys", func(t *testing.T) {
		entries, wantKeys, wantVals, backingCap := makeEntries(true)
		pCharge, _, ok := MeasureCOWPrebuiltBulk(entries)
		if !ok {
			t.Fatalf("MeasureCOWPrebuiltBulk failed")
		}
		pb := BuildCOWPrebuiltBulkOwnedValues(entries, pCharge, backingCap)
		verifyPB(t, "owned_values", pb, entries, wantKeys, wantVals, bytesToStringZeroCopy)
	})

	t.Run("non_empty_prebuilt_chunked_keys", func(t *testing.T) {
		entries, wantKeys, wantVals, _ := makeEntries(true)
		pCharge, _, ok := MeasureCOWPrebuiltBulk(entries)
		if !ok {
			t.Fatalf("MeasureCOWPrebuiltBulk failed")
		}
		pb := BuildCOWPrebuiltBulk(entries, pCharge)
		verifyPB(t, "non_empty", pb, entries, wantKeys, wantVals, false)
	})

	t.Run("empty_inline_chunked_keys", func(t *testing.T) {
		entries, wantKeys, wantVals, _ := makeEntries(false)
		pCharge, _, ok := MeasureCOWPrebuiltBulk(entries)
		if !ok {
			t.Fatalf("MeasureCOWPrebuiltBulk failed")
		}
		pb := BuildCOWPrebuiltBulk(entries, pCharge)
		verifyPB(t, "empty_inline", pb, entries, wantKeys, wantVals, false)
	})

	t.Run("direct_cliff_and_tight_budget", func(t *testing.T) {
		entries, wantKeys, _, _ := makeEntries(false)
		var totalKeyBytes, perKeyAdmitted uint64
		for i := range entries {
			kl := uint64(len(entries[i].Key))
			totalKeyBytes += kl
			perKeyAdmitted += cowAllocation(kl)
		}
		if cowAllocation(totalKeyBytes) <= perKeyAdmitted {
			t.Fatalf("precondition failed: cowAllocation(%d)=%d <= perKeyAdmitted=%d", totalKeyBytes, cowAllocation(totalKeyBytes), perKeyAdmitted)
		}
		// Confirm the 32 KiB slab packs the first 2183 keys (32,745B <= 32,752B)
		// into a single arena. On 64-bit, the 317 tail keys also pack into <=512B
		// chunks (<= 25 total allocs); on 32-bit, AllocationCharge adds +16 above
		// 128B so tail chunks fall back to per-key strings (<= 350 allocs vs 2500).
		runEntries := make([]cowDeltaEntry, n)
		allocs := testing.AllocsPerRun(5, func() {
			cowPackChunkedKeyStrings(entries, runEntries, totalKeyBytes, perKeyAdmitted, perKeyAdmitted)
		})
		maxAllocs := 25.0
		if strconv.IntSize < 64 {
			maxAllocs = 350
		}
		if bytesToStringZeroCopy && allocs > maxAllocs {
			t.Fatalf("cowPackChunkedKeyStrings allocs=%v want <= %v (intSize=%d; cliff step-back should pack 32KiB slab)", allocs, maxAllocs, strconv.IntSize)
		}
		for i := range wantKeys {
			if runEntries[i].key != wantKeys[i] {
				t.Fatalf("key[%d]=%q want %q", i, runEntries[i].key, wantKeys[i])
			}
		}

		// Tighter keyBudget clamping (exact 32768 limit) must still preserve exact parity.
		runEntriesTight := make([]cowDeltaEntry, n)
		cowPackChunkedKeyStrings(entries, runEntriesTight, totalKeyBytes, perKeyAdmitted, 32768)
		for i := range wantKeys {
			if runEntriesTight[i].key != wantKeys[i] {
				t.Fatalf("tight budget key[%d]=%q want %q", i, runEntriesTight[i].key, wantKeys[i])
			}
		}
	})
}
