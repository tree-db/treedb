package query

import (
	"encoding/binary"
	"testing"
)

func TestArch3_PrefetchBatch8AndStagedConsumeParity(t *testing.T) {
	// Verify prefetchReadBatch8 handles nil and non-nil pointers safely.
	var buf [64]byte
	ptrs := [8]*byte{nil, &buf[0], nil, &buf[16], &buf[32], nil, &buf[63], nil}
	prefetchReadBatch8(&ptrs)

	// Verify consumeChunkString staged 8-way loop handles boundary counts,
	// intra-batch duplicate keys, cross-part dictRefs, and table growth.
	reg := newRadixDictRefRegistry(0)
	arenaA := []byte("http://example.com/ahttp://example.com/bhttp://example.com/c")
	offsA := []uint32{0, 20, 40, 60}
	refA, ok := reg.register(arenaA, offsA)
	if !ok {
		t.Fatal("register A failed")
	}
	arenaB := []byte("http://example.com/bhttp://example.com/dhttp://example.com/a")
	offsB := []uint32{0, 20, 40, 60}
	refB, ok := reg.register(arenaB, offsB)
	if !ok {
		t.Fatal("register B failed")
	}
	refs := reg.snapshot()

	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		countStarOnly: true,
		dictPreAggStr: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    20,
	}

	for _, nRecs := range []int{0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 257} {
		tbl, err := newRadixPartTable(plan, 0, 16, 0, NullSemanticsSQL, false)
		if err != nil {
			t.Fatalf("newRadixPartTable: %v", err)
		}
		tbl.dictRefs = refs
		chunk := make([]byte, nRecs*24)
		wantCounts := map[string]int64{}
		for i := 0; i < nRecs; i++ {
			useB := i%2 == 1
			code := uint32(i % 3)
			var refID uint32
			var s []byte
			if useB {
				refID = refB
				s = arenaB[offsB[code]:offsB[code+1]]
			} else {
				refID = refA
				s = arenaA[offsA[code]:offsA[code+1]]
			}
			h := radixHashString(s, false, 0)
			refCode := (uint64(refID) << 32) | uint64(code)
			cnt := int64((i % 5) + 1)
			wantCounts[string(s)] += cnt

			off := i * 24
			binary.LittleEndian.PutUint64(chunk[off:off+8], packRadixHdr(h, radixDictRefFlag))
			binary.LittleEndian.PutUint64(chunk[off+8:off+16], refCode)
			binary.LittleEndian.PutUint64(chunk[off+16:off+24], uint64(cnt))
		}
		if err := tbl.consumeChunkString(t.Context(), chunk); err != nil {
			t.Fatalf("nRecs=%d consumeChunkString: %v", nRecs, err)
		}
		if tbl.count != len(wantCounts) {
			t.Fatalf("nRecs=%d group count=%d, want %d", nRecs, tbl.count, len(wantCounts))
		}
		for gi := 0; gi < tbl.count; gi++ {
			e := tbl.entStr[gi]
			gotStr := string(resolveRadixDictRef(refs, e.off))
			if tbl.counts[gi] != wantCounts[gotStr] {
				t.Fatalf("nRecs=%d key=%q count=%d, want %d", nRecs, gotStr, tbl.counts[gi], wantCounts[gotStr])
			}
		}
	}
}
