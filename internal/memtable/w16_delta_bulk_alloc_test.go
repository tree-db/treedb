package memtable

import (
	"bytes"
	"fmt"
	"testing"
	"unsafe"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func w16MakeDeltaMutations(start, count, step int) []COWMutation {
	out := make([]COWMutation, count)
	val := bytes.Repeat([]byte("v"), 24)
	for i := 0; i < count; i++ {
		out[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("k-%06d", start+i*step)),
			Value: val,
			Flags: node.FlagInline,
		}
	}
	return out
}

func w16AdmittedPayload(entries []COWMutation) uint64 {
	var totalKey, totalVal, perKey, perVal uint64
	for i := range entries {
		e := &entries[i]
		kl := uint64(len(e.Key))
		totalKey += kl
		perKey += cowAllocation(kl)
		if _, isConst := cowIsEmptyConstantValue(*e); !isConst {
			vl := uint64(cowValueMetadataBytes + len(e.Value))
			totalVal += vl
			perVal += cowAllocation(vl)
		}
	}
	kLim := perKey
	if totalKey > 0 {
		if kc := cowAllocation(totalKey); kc < kLim {
			kLim = kc
		}
	}
	vLim := perVal
	if totalVal > 0 {
		if vc := cowAllocation(totalVal); vc < vLim {
			vLim = vc
		}
	}
	return kLim + vLim
}

func TestW16_CowDeltaL1BuildMergeBatch_ChargeParityAndCoalescing(t *testing.T) {
	priv := new(btree.Map[string, cowValue])

	// Sweep batch sizes 2..63 into l1==nil, verifying actual <= planned,
	// cap==len on every chunk slice, and exact entry count/order.
	for n := 2; n <= cowDeltaBatchMaxEntries; n++ {
		entries := w16MakeDeltaMutations(0, n, 2)
		payload := w16AdmittedPayload(entries)
		plan := cowDeltaL1PlanMergeBatch(nil, nil, entries)
		got, added, _, actual := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, entries, payload, false, plan)
		if actual > plan.nodeCharge {
			t.Fatalf("n=%d: actual charge %d > planned %d", n, actual, plan.nodeCharge)
		}
		if added != n || got.count != n || len(got.chunks) != plan.outChunks {
			t.Fatalf("n=%d: added=%d count=%d chunks=%d want %d/%d/%d", n, added, got.count, len(got.chunks), n, n, plan.outChunks)
		}
		pos := 0
		for ci, ch := range got.chunks {
			if cap(ch.entries) != len(ch.entries) {
				t.Fatalf("n=%d chunk %d: cap=%d != len=%d", n, ci, cap(ch.entries), len(ch.entries))
			}
			if ch.minKey != ch.entries[0].key {
				t.Fatalf("n=%d chunk %d: minKey mismatch", n, ci)
			}
			for _, e := range ch.entries {
				if e.key != string(entries[pos].Key) {
					t.Fatalf("n=%d pos %d: key=%q want %q", n, pos, e.key, entries[pos].Key)
				}
				pos++
			}
		}
	}

	// Verify m=63 coalesces into <=2 allocs (1 fused header+chunks + 1 entry backing)
	// and m=64 does not inflate charge above plan.nodeCharge.
	e63 := w16MakeDeltaMutations(0, 63, 2)
	p63 := w16AdmittedPayload(e63)
	plan63 := cowDeltaL1PlanMergeBatch(nil, nil, e63)
	var sink *cowDeltaL1
	l1Allocs := testing.AllocsPerRun(50, func() {
		got, _, _, actual := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, e63, p63, true, plan63)
		if actual > plan63.nodeCharge {
			t.Fatalf("m=63 actual=%d > planned=%d", actual, plan63.nodeCharge)
		}
		sink = got
	})
	_ = sink
	// Entry backing (1) + fused header (1) + value/key arena (1).
	if l1Allocs > 3 {
		t.Fatalf("m=63 l1==nil allocs/op = %.1f, want <= 3", l1Allocs)
	}

	l0 := []cowDeltaEntry{{key: "k-999999", value: cowEmptyInlineValue}}
	plan64 := cowDeltaL1PlanMergeBatch(nil, l0, e63)
	got64, _, _, actual64 := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, l0, e63, p63, true, plan64)
	if actual64 > plan64.nodeCharge || got64.count != 64 {
		t.Fatalf("m=64 actual=%d planned=%d count=%d", actual64, plan64.nodeCharge, got64.count)
	}
}

func TestW16_CowDeltaL1BuildMergeBatch_PartialMergeRetentionBound(t *testing.T) {
	priv := new(btree.Map[string, cowValue])
	// Build a 64-chunk L1 (1024 entries, each chunk has 16 entries with its own backing).
	const numChunks = 64
	chunks := make([]cowDeltaChunk, numChunks)
	for ci := 0; ci < numChunks; ci++ {
		ce := make([]cowDeltaEntry, cowDeltaChunkMax)
		for ei := 0; ei < cowDeltaChunkMax; ei++ {
			k := fmt.Sprintf("k-%06d", (ci*cowDeltaChunkMax+ei)*10)
			ce[ei] = cowDeltaEntry{key: k, value: cowEmptyInlineValue}
		}
		chunks[ci] = cowDeltaChunk{minKey: ce[0].key, entries: ce}
	}
	base := &cowDeltaL1{
		chunks: chunks,
		count:  numChunks * cowDeltaChunkMax,
		maxKey: chunks[numChunks-1].entries[cowDeltaChunkMax-1].key,
	}

	// Partial merge touching ONLY chunk 0 with 4 new keys (mergedLen = 20 -> split [10, 10]).
	entries := []COWMutation{
		{Key: []byte("k-000001"), Flags: node.FlagInline},
		{Key: []byte("k-000002"), Flags: node.FlagInline},
		{Key: []byte("k-000003"), Flags: node.FlagInline},
		{Key: []byte("k-000004"), Flags: node.FlagInline},
	}
	payload := w16AdmittedPayload(entries)
	plan := cowDeltaL1PlanMergeBatch(base, nil, entries)
	next, added, _, actual := cowDeltaL1BuildMergeBatch(priv, "", false, nil, base, nil, entries, payload, false, plan)
	if actual > plan.nodeCharge {
		t.Fatalf("partial merge actual=%d > planned=%d", actual, plan.nodeCharge)
	}
	if added != 4 || next.count != base.count+4 {
		t.Fatalf("partial merge added=%d count=%d want 4/%d", added, next.count, base.count+4)
	}
	if len(next.chunks) != numChunks+1 {
		t.Fatalf("partial merge chunks=%d want %d", len(next.chunks), numChunks+1)
	}
	// The two split sibling chunks from chunk 0 must share one bounded backing (20 entries <= 63).
	p0 := uintptr(unsafe.Pointer(unsafe.SliceData(next.chunks[0].entries)))
	p1 := uintptr(unsafe.Pointer(unsafe.SliceData(next.chunks[1].entries)))
	span := p1 - p0
	if span != uintptr(len(next.chunks[0].entries))*unsafe.Sizeof(cowDeltaEntry{}) {
		t.Fatalf("expected split siblings [10,10] to share contiguous backing, got span=%d", span)
	}
	// Every untouched sibling chunk (chunks[1..63]) must keep its exact original slice pointer.
	for ci := 1; ci < numChunks; ci++ {
		gotPtr := unsafe.SliceData(next.chunks[ci+1].entries)
		wantPtr := unsafe.SliceData(base.chunks[ci].entries)
		if gotPtr != wantPtr {
			t.Fatalf("untouched chunk %d pointer changed: got %p want %p", ci, gotPtr, wantPtr)
		}
	}
}

func TestW16_CowBulkInitPayloadEncoder_Path35ParityAndCharge(t *testing.T) {
	cases := []struct {
		name      string
		n         int
		keyLen    int
		valLen    int
		wantBr    int // 1: totalValBytes < slab, 2: totalKeyBytes < slab
		wantSplit bool
	}{
		// totalVal=224000, totalKey=56000, slab=278528 -> Path 3.5 branch 1.
		{name: "branch1_val39B_exact64", n: 3500, keyLen: 16, valLen: 39, wantBr: 1, wantSplit: true},
		// totalVal=33792 >= slab=32768, totalKey=4224 < slab, rem=28544=223*128 exact -> Path 3.5 branch 2.
		{name: "branch2_keysSmallerThanSlab", n: 264, keyLen: 16, valLen: 103, wantBr: 2, wantSplit: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			muts := make([]COWMutation, tc.n)
			for i := range muts {
				k := make([]byte, tc.keyLen)
				copy(k, fmt.Sprintf("k%015d", i))
				v := bytes.Repeat([]byte{byte('a' + i%26)}, tc.valLen)
				muts[i] = COWMutation{Key: k, Value: v, Flags: node.FlagInline}
			}
			admitted := w16AdmittedPayload(muts)
			enc := cowBulkInitPayloadEncoder(muts, admitted)
			if tc.wantBr == 1 {
				if enc.valArenaEnd != tc.n || enc.keyArenaEnd <= 0 || enc.keyArenaEnd >= tc.n || !enc.useKeyCur || enc.useValCur {
					t.Fatalf("expected Path 3.5 branch 1, got valEnd=%d keyEnd=%d useKeyCur=%v useValCur=%v", enc.valArenaEnd, enc.keyArenaEnd, enc.useKeyCur, enc.useValCur)
				}
			} else if tc.wantBr == 2 {
				if enc.keyArenaEnd != tc.n || enc.valArenaEnd <= 0 || enc.valArenaEnd >= tc.n || !enc.useValCur || enc.useKeyCur {
					t.Fatalf("expected Path 3.5 branch 2, got valEnd=%d keyEnd=%d useKeyCur=%v useValCur=%v", enc.valArenaEnd, enc.keyArenaEnd, enc.useKeyCur, enc.useValCur)
				}
			}
			got := make([]cowDeltaEntry, len(muts))
			for i, e := range muts {
				got[i] = enc.encode(i, e)
			}
			if actual := enc.actualCharge(); actual > admitted {
				t.Fatalf("actualCharge=%d > admitted=%d", actual, admitted)
			}
			// Mutate source buffers and verify encoded snapshot remains immutable.
			wantKeys := make([]string, len(muts))
			wantVals := make([][]byte, len(muts))
			for i := range muts {
				wantKeys[i] = string(muts[i].Key)
				wantVals[i] = append([]byte(nil), muts[i].Value...)
				muts[i].Key[0] = 'X'
				if len(muts[i].Value) > 0 {
					muts[i].Value[0] = 'Z'
				}
			}
			for i := range got {
				if got[i].key != wantKeys[i] {
					t.Fatalf("entry %d key mutated: got %q want %q", i, got[i].key, wantKeys[i])
				}
				rec := got[i].value.record(got[i].key)
				if rec.Value != string(wantVals[i]) {
					t.Fatalf("entry %d value mutated", i)
				}
			}
		})
	}
}

func BenchmarkW16_CowDeltaL1BuildMergeBatch_L1Nil63(b *testing.B) {
	priv := new(btree.Map[string, cowValue])
	entries := w16MakeDeltaMutations(0, 63, 2)
	payload := w16AdmittedPayload(entries)
	plan := cowDeltaL1PlanMergeBatch(nil, nil, entries)
	var sink *cowDeltaL1
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, _, _, _ := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, entries, payload, true, plan)
		sink = got
	}
	_ = sink
}

func BenchmarkW16_CowDeltaL1BuildMergeBatch_PartialTouch(b *testing.B) {
	priv := new(btree.Map[string, cowValue])
	const numChunks = 64
	chunks := make([]cowDeltaChunk, numChunks)
	for ci := 0; ci < numChunks; ci++ {
		ce := make([]cowDeltaEntry, cowDeltaChunkMax)
		for ei := 0; ei < cowDeltaChunkMax; ei++ {
			ce[ei] = cowDeltaEntry{key: fmt.Sprintf("k-%06d", (ci*cowDeltaChunkMax+ei)*10), value: cowEmptyInlineValue}
		}
		chunks[ci] = cowDeltaChunk{minKey: ce[0].key, entries: ce}
	}
	base := &cowDeltaL1{
		chunks: chunks,
		count:  numChunks * cowDeltaChunkMax,
		maxKey: chunks[numChunks-1].entries[cowDeltaChunkMax-1].key,
	}
	entries := []COWMutation{
		{Key: []byte("k-000001"), Flags: node.FlagInline},
		{Key: []byte("k-000002"), Flags: node.FlagInline},
		{Key: []byte("k-000003"), Flags: node.FlagInline},
		{Key: []byte("k-000004"), Flags: node.FlagInline},
	}
	payload := w16AdmittedPayload(entries)
	plan := cowDeltaL1PlanMergeBatch(base, nil, entries)
	var sink *cowDeltaL1
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, _, _, _ := cowDeltaL1BuildMergeBatch(priv, "", false, nil, base, nil, entries, payload, false, plan)
		sink = got
	}
	_ = sink
}
