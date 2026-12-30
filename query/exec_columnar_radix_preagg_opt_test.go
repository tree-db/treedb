package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"treedb.dev/collections"
)

func TestWriteRadixWords_ExactParityAllWidths(t *testing.T) {
	const guard byte = 0xA5
	for _, n := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 16} {
		words := make([]uint64, n)
		for i := range words {
			words[i] = (uint64(i+1) * 0x9e3779b97f4a7c15) ^ 0x0123456789abcdef
		}
		for _, off := range []int{0, 4, 8, 13, 32} {
			total := off + n*8 + 16
			got := make([]byte, total)
			want := make([]byte, total)
			for i := range got {
				got[i] = guard
				want[i] = guard
			}
			writeRadixWords(got, off, words)
			for i, w := range words {
				binary.LittleEndian.PutUint64(want[off+i*8:], w)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("writeRadixWords(n=%d, off=%d) mismatch:\ngot =%x\nwant=%x", n, off, got, want)
			}
		}
	}
}

func makeImmutableTestDictSlice(vals []string) *collections.ProjectedColumnSlice {
	var arena []byte
	offsets := make([]uint32, len(vals)+1)
	hashes := make([]uint64, len(vals))
	for i, s := range vals {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
		hashes[i] = radixHashString([]byte(s), false, 0)
	}
	offsets[len(vals)] = uint32(len(arena))
	return &collections.ProjectedColumnSlice{
		Name:          "SearchPhrase",
		Kind:          collections.ProjectedColumnString,
		Dict:          vals,
		DictArena:     arena,
		DictOffsets:   offsets,
		DictHashes:    hashes,
		DictImmutable: true,
		DictSorted:    len(vals) > 0 && vals[0] == "",
	}
}

func TestRadixFlushLocalPreAggDictPart_StagedAndUnstagedCompactWidths(t *testing.T) {
	ctx := context.Background()
	dictVals := make([]string, 64)
	dictVals[0] = ""
	for i := 1; i < len(dictVals); i++ {
		dictVals[i] = fmt.Sprintf("term-%03d", i)
	}
	sc := makeImmutableTestDictSlice(dictVals)

	for _, tc := range []struct {
		name     string
		numParts int
		entries  int
	}{
		{"Staged256Parts_2048Entries", 256, 2048},
		{"Unstaged16Parts_256Entries", 16, 256},
	} {
		t.Run("Int64String_"+tc.name, func(t *testing.T) {
			shift := uint(64 - 8)
			if tc.numParts == 16 {
				shift = 60
			}
			store := newRadixSpillStore(tc.numParts, 0, "")
			defer store.Close()

			reg := newRadixDictRefRegistry(0)
			zc := acquireRadixPhase1ZeroCopyBufs(tc.numParts)
			w := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
				dictReg:  reg,
			}
			defer w.release()

			plan := &radixGroupByPlan{
				shape:         radixShapeInt64String,
				countStarOnly: true,
				packHashMask:  true,
				preAggBit:     1 << 2,
				keyOffset:     8,
				aggs:          []radixAggSpec{{op: AggCountStar}},
			}
			lp := &radixLocalPreAgg{
				plan:       plan,
				entI64Dict: make([]radixLocalEntryI64Dict, tc.entries),
				counts:     make([]int64, tc.entries),
				count:      tc.entries,
			}
			type key struct {
				k0     int64
				isNull bool
				s      string
			}
			want := make(map[key]int64, tc.entries)
			for i := 0; i < tc.entries; i++ {
				k0 := int64(i * 17)
				switch i % 4 {
				case 0:
					lp.entI64Dict[i] = radixLocalEntryI64Dict{k0: k0, nullMask: 2}
					lp.counts[i] = 3
					want[key{k0: k0, isNull: true}] += 3
				case 1:
					code := uint32(i % len(dictVals))
					lp.entI64Dict[i] = radixLocalEntryI64Dict{k0: k0, code: code}
					lp.counts[i] = 1
					want[key{k0: k0, s: dictVals[code]}] += 1
				case 2:
					lp.entI64Dict[i] = radixLocalEntryI64Dict{k0: k0, code: 0}
					lp.counts[i] = 1
					want[key{k0: k0, s: ""}] += 1
				default:
					code := uint32(i % len(dictVals))
					lp.entI64Dict[i] = radixLocalEntryI64Dict{k0: k0, code: code}
					lp.counts[i] = 7
					want[key{k0: k0, s: dictVals[code]}] += 7
				}
			}
			w.localPreAgg = lp

			if err := w.flushLocalPreAggDictPart(ctx, sc, store, shift, 0); err != nil {
				t.Fatalf("flushLocalPreAggDictPart: %v", err)
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}

			got := make(map[key]int64, tc.entries)
			refs := reg.snapshot()
			var scratch []byte
			var seen24, seen32, seenNull int
			for p := 0; p < tc.numParts; p++ {
				if err := store.ForEachChunk(p, &scratch, func(chunk []byte) error {
					pos := 0
					for pos < len(chunk) {
						hdr := binary.LittleEndian.Uint64(chunk[pos : pos+8])
						hf := byte(hdr >> 56)
						if hf&radixDictRefFlag != 0 {
							k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
							var cnt int64 = 1
							var refCode uint64
							if hf&byte(plan.preAggBit) != 0 {
								cnt = int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
								refCode = binary.LittleEndian.Uint64(chunk[pos+24 : pos+32])
								pos += 32
								seen32++
							} else {
								refCode = binary.LittleEndian.Uint64(chunk[pos+16 : pos+24])
								pos += 24
								seen24++
							}
							sb := resolveRadixDictRef(refs, refCode)
							got[key{k0: k0, s: string(sb)}] += cnt
						} else {
							k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
							cnt := int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
							strLen := int(binary.LittleEndian.Uint32(chunk[pos+24 : pos+28]))
							if strLen != 0 || hf&2 == 0 {
								return fmt.Errorf("unexpected inline record hf=%#x strLen=%d", hf, strLen)
							}
							pos += 28
							seenNull++
							got[key{k0: k0, isNull: true}] += cnt
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("decode part %d: %v", p, err)
				}
			}
			if seen24 == 0 || seen32 == 0 || seenNull == 0 {
				t.Fatalf("expected all record widths: seen24=%d seen32=%d seenNull=%d", seen24, seen32, seenNull)
			}
			if len(got) != len(want) {
				t.Fatalf("distinct key mismatch: got=%d want=%d", len(got), len(want))
			}
			for k, wc := range want {
				if got[k] != wc {
					t.Fatalf("count mismatch for %+v: got=%d want=%d", k, got[k], wc)
				}
			}
		})

		t.Run("Int64Int64String_"+tc.name, func(t *testing.T) {
			shift := uint(64 - 8)
			if tc.numParts == 16 {
				shift = 60
			}
			store := newRadixSpillStore(tc.numParts, 0, "")
			defer store.Close()

			reg := newRadixDictRefRegistry(0)
			zc := acquireRadixPhase1ZeroCopyBufs(tc.numParts)
			w := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
				dictReg:  reg,
			}
			defer w.release()

			plan := &radixGroupByPlan{
				shape:         radixShapeInt64Int64String,
				countStarOnly: true,
				packHashMask:  true,
				preAggBit:     1 << 3,
				keyOffset:     8,
				aggs:          []radixAggSpec{{op: AggCountStar}},
			}
			lp := &radixLocalPreAgg{
				plan:          plan,
				entI64I64Dict: make([]radixLocalEntryI64I64Dict, tc.entries),
				counts:        make([]int64, tc.entries),
				count:         tc.entries,
			}
			type key struct {
				k0, k1 int64
				isNull bool
				s      string
			}
			want := make(map[key]int64, tc.entries)
			for i := 0; i < tc.entries; i++ {
				k0 := int64(i * 19)
				k1 := int64(i % 60)
				switch i % 3 {
				case 0:
					lp.entI64I64Dict[i] = radixLocalEntryI64I64Dict{k0: k0, k1: k1, nullMask: 4}
					lp.counts[i] = 2
					want[key{k0: k0, k1: k1, isNull: true}] += 2
				case 1:
					code := uint32(i % len(dictVals))
					lp.entI64I64Dict[i] = radixLocalEntryI64I64Dict{k0: k0, k1: k1, code: code}
					lp.counts[i] = 1
					want[key{k0: k0, k1: k1, s: dictVals[code]}] += 1
				default:
					code := uint32(i % len(dictVals))
					lp.entI64I64Dict[i] = radixLocalEntryI64I64Dict{k0: k0, k1: k1, code: code}
					lp.counts[i] = 9
					want[key{k0: k0, k1: k1, s: dictVals[code]}] += 9
				}
			}
			w.localPreAgg = lp

			if err := w.flushLocalPreAggDictPart(ctx, sc, store, shift, 0); err != nil {
				t.Fatalf("flushLocalPreAggDictPart: %v", err)
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}

			got := make(map[key]int64, tc.entries)
			refs := reg.snapshot()
			var scratch []byte
			var seen32, seen40, seenNull int
			for p := 0; p < tc.numParts; p++ {
				if err := store.ForEachChunk(p, &scratch, func(chunk []byte) error {
					pos := 0
					for pos < len(chunk) {
						hdr := binary.LittleEndian.Uint64(chunk[pos : pos+8])
						hf := byte(hdr >> 56)
						if hf&radixDictRefFlag != 0 {
							k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
							k1 := int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
							var cnt int64 = 1
							var refCode uint64
							if hf&byte(plan.preAggBit) != 0 {
								cnt = int64(binary.LittleEndian.Uint64(chunk[pos+24 : pos+32]))
								refCode = binary.LittleEndian.Uint64(chunk[pos+32 : pos+40])
								pos += 40
								seen40++
							} else {
								refCode = binary.LittleEndian.Uint64(chunk[pos+24 : pos+32])
								pos += 32
								seen32++
							}
							sb := resolveRadixDictRef(refs, refCode)
							got[key{k0: k0, k1: k1, s: string(sb)}] += cnt
						} else {
							k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
							k1 := int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
							cnt := int64(binary.LittleEndian.Uint64(chunk[pos+24 : pos+32]))
							strLen := int(binary.LittleEndian.Uint32(chunk[pos+32 : pos+36]))
							if strLen != 0 || hf&4 == 0 {
								return fmt.Errorf("unexpected inline record hf=%#x strLen=%d", hf, strLen)
							}
							pos += 36
							seenNull++
							got[key{k0: k0, k1: k1, isNull: true}] += cnt
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("decode part %d: %v", p, err)
				}
			}
			if seen32 == 0 || seen40 == 0 || seenNull == 0 {
				t.Fatalf("expected all record widths: seen32=%d seen40=%d seenNull=%d", seen32, seen40, seenNull)
			}
			if len(got) != len(want) {
				t.Fatalf("distinct key mismatch: got=%d want=%d", len(got), len(want))
			}
			for k, wc := range want {
				if got[k] != wc {
					t.Fatalf("count mismatch for %+v: got=%d want=%d", k, got[k], wc)
				}
			}
		})
	}
}

func TestRadixScatterDenseI64StrCodes_L1SuperBucketStagingParity(t *testing.T) {
	ctx := context.Background()
	const (
		numParts  = 256
		shift     = 64 - 8
		batchRows = 4096
	)
	dictVals := make([]string, 128)
	dictVals[0] = ""
	for i := 1; i < len(dictVals); i++ {
		dictVals[i] = fmt.Sprintf("kw-%03d", i)
	}
	sc := makeImmutableTestDictSlice(dictVals)

	k0s := make([]int64, batchRows)
	codes := make([]uint32, batchRows)
	type key struct {
		k0     int64
		isNull bool
		s      string
	}
	want := make(map[key]int64)
	r := 0
	for r < batchRows {
		k0 := int64(10000 + r)
		var code uint32
		switch r % 7 {
		case 0:
			code = uint32(len(dictVals)) // out-of-range -> NULL string
		case 1:
			code = 0 // empty string ""
		default:
			code = uint32(1 + (r % (len(dictVals) - 1)))
		}
		runLen := 1
		if r%3 == 0 {
			runLen = min(4, batchRows-r)
		}
		for j := 0; j < runLen; j++ {
			k0s[r+j] = k0
			codes[r+j] = code
			if int(code) >= len(dictVals) {
				want[key{k0: k0, isNull: true}]++
			} else {
				want[key{k0: k0, s: dictVals[code]}]++
			}
		}
		r += runLen
	}

	for _, preFlag := range []byte{1 << 2, 0} {
		t.Run(fmt.Sprintf("preFlag_%d", preFlag), func(t *testing.T) {
			store := newRadixSpillStore(numParts, 0, "")
			defer store.Close()

			reg := newRadixDictRefRegistry(0)
			zc := acquireRadixPhase1ZeroCopyBufs(numParts)
			w := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
				dictReg:  reg,
			}
			defer w.release()

			if err := scatterDenseI64StrCodes(ctx, w, store, shift, numParts, -1, preFlag, k0s, codes, sc, 0, batchRows, false, nil); err != nil {
				t.Fatalf("scatterDenseI64StrCodes: %v", err)
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}

			got := make(map[key]int64)
			refs := reg.snapshot()
			var scratch []byte
			for p := 0; p < numParts; p++ {
				if err := store.ForEachChunk(p, &scratch, func(chunk []byte) error {
					pos := 0
					for pos < len(chunk) {
						hdr := binary.LittleEndian.Uint64(chunk[pos : pos+8])
						hf := byte(hdr >> 56)
						if hf&radixDictRefFlag != 0 {
							k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
							var cnt int64 = 1
							var refCode uint64
							if preFlag != 0 && hf&preFlag != 0 {
								cnt = int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
								refCode = binary.LittleEndian.Uint64(chunk[pos+24 : pos+32])
								pos += 32
							} else {
								refCode = binary.LittleEndian.Uint64(chunk[pos+16 : pos+24])
								pos += 24
							}
							sb := resolveRadixDictRef(refs, refCode)
							got[key{k0: k0, s: string(sb)}] += cnt
						} else {
							k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
							var cnt int64 = 1
							if preFlag != 0 && hf&preFlag != 0 {
								cnt = int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
								pos += 28
							} else {
								pos += 20
							}
							got[key{k0: k0, isNull: true}] += cnt
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("decode part %d: %v", p, err)
				}
			}
			if preFlag != 0 {
				if len(got) != len(want) {
					t.Fatalf("distinct key mismatch: got=%d want=%d", len(got), len(want))
				}
				for k, wc := range want {
					if got[k] != wc {
						t.Fatalf("count mismatch for %+v: got=%d want=%d", k, got[k], wc)
					}
				}
			} else {
				// Distinct mode (preFlag == 0): exact key set, count >= 1 per key.
				if len(got) != len(want) {
					t.Fatalf("distinct key mismatch: got=%d want=%d", len(got), len(want))
				}
				for k := range want {
					if got[k] < 1 {
						t.Fatalf("missing key %+v", k)
					}
				}
			}
		})
	}
}

func TestRadixDictPreAgg_MidCheckBailoutAndLowCardCollapse(t *testing.T) {
	ctx := context.Background()
	dictVals := make([]string, 256)
	dictVals[0] = ""
	for i := 1; i < len(dictVals); i++ {
		dictVals[i] = fmt.Sprintf("phrase-%03d", i)
	}
	sc := makeImmutableTestDictSlice(dictVals)

	t.Run("Unit_NearUniqueBailsAtEarlyCheckAndHandsOffToStagedScatter", func(t *testing.T) {
		const (
			numParts  = 256
			shift     = 64 - 8
			batchRows = 6000
		)
		// Near-unique stream (~1.02x collapse -> unique/rows ~= 0.98):
		// Bails out at earlyCheck=256 and hands off the suffix to L1-staged scatterDenseI64StrCodes.
		k0s := make([]int64, batchRows)
		codes := make([]uint32, batchRows)
		for i := 0; i < batchRows; i++ {
			id := int64(i)
			if i%50 == 1 {
				id = int64(i - 1)
			}
			k0s[i] = id
			codes[i] = uint32(id % int64(len(dictVals)))
		}

		store := newRadixSpillStore(numParts, 0, "")
		defer store.Close()
		reg := newRadixDictRefRegistry(0)
		zc := acquireRadixPhase1ZeroCopyBufs(numParts)
		plan := &radixGroupByPlan{
			shape:               radixShapeInt64String,
			countStarOnly:       true,
			packHashMask:        true,
			preAggBit:           1 << 2,
			keyOffset:           8,
			supportsLocalPreAgg: true,
			aggs:                []radixAggSpec{{op: AggCountStar}},
		}
		lp := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, -1)
		w := &radixPhase1Worker{
			zcMeta:      zc,
			zeroCopy:    true,
			maxSlab:     radixMemSlabTinyBytes,
			bufs:        zc.bufs,
			counts:      zc.counts,
			flushes:     zc.flushes,
			dictReg:     reg,
			localPreAgg: lp,
		}
		defer w.release()

		done, startRow, _, err := tryLocalPreAggDenseI64DictCountStar(
			ctx, k0s, codes, sc, uint32(len(dictVals)), batchRows, w, store, shift, -1, false, nil, false,
		)
		if err != nil {
			t.Fatalf("tryLocalPreAggDenseI64DictCountStar: %v", err)
		}
		if done {
			t.Fatalf("expected earlyCheck bailout for near-unique stream, got done=true")
		}
		if startRow < 256 || startRow > 320 {
			t.Fatalf("expected bailout around earlyCheck=256, got startRow=%d", startRow)
		}
		if lp.lowHitStrikes != 1 || lp.partSkipLeft != radixLocalPreAggPartSkipInit {
			t.Fatalf("expected strike=1 partSkip=%d, got strike=%d partSkip=%d",
				radixLocalPreAggPartSkipInit, lp.lowHitStrikes, lp.partSkipLeft)
		}
		// Hand off remaining suffix to L1-staged scatterDenseI64StrCodes and verify exact parity.
		if err := scatterDenseI64StrCodes(ctx, w, store, shift, numParts, -1, byte(plan.preAggBit), k0s, codes, sc, startRow, batchRows, false, nil); err != nil {
			t.Fatalf("scatterDenseI64StrCodes suffix: %v", err)
		}
		if err := w.flushAll(store); err != nil {
			t.Fatalf("flushAll: %v", err)
		}

		type key struct {
			k0 int64
			s  string
		}
		want := make(map[key]int64)
		for i := 0; i < batchRows; i++ {
			want[key{k0: k0s[i], s: dictVals[codes[i]]}]++
		}
		got := make(map[key]int64)
		refs := reg.snapshot()
		var scratch []byte
		for p := 0; p < numParts; p++ {
			if err := store.ForEachChunk(p, &scratch, func(chunk []byte) error {
				pos := 0
				for pos < len(chunk) {
					hdr := binary.LittleEndian.Uint64(chunk[pos : pos+8])
					hf := byte(hdr >> 56)
					k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
					var cnt int64 = 1
					var refCode uint64
					if hf&byte(plan.preAggBit) != 0 {
						cnt = int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
						refCode = binary.LittleEndian.Uint64(chunk[pos+24 : pos+32])
						pos += 32
					} else {
						refCode = binary.LittleEndian.Uint64(chunk[pos+16 : pos+24])
						pos += 24
					}
					got[key{k0: k0, s: string(resolveRadixDictRef(refs, refCode))}] += cnt
				}
				return nil
			}); err != nil {
				t.Fatalf("decode part %d: %v", p, err)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("key count mismatch: got=%d want=%d", len(got), len(want))
		}
		for k, wc := range want {
			if got[k] != wc {
				t.Fatalf("count mismatch for %+v: got=%d want=%d", k, got[k], wc)
			}
		}
	})

	t.Run("Unit_ModerateCollapse1_5xStaysInPreAgg", func(t *testing.T) {
		const (
			numParts  = 256
			shift     = 64 - 8
			batchRows = 6000
		)
		// ~1.5x collapse (unique/rows ~= 0.67, above the 1.14x cutoff):
		// Must stay in local pre-agg (preserving Q18-style in-part collapse).
		k0s := make([]int64, batchRows)
		codes := make([]uint32, batchRows)
		for i := 0; i < batchRows; i++ {
			grp := i / 3
			var id int64
			if i%3 == 1 {
				id = int64(grp*2 + 1)
			} else {
				id = int64(grp * 2)
			}
			k0s[i] = id
			codes[i] = uint32(id % int64(len(dictVals)))
		}
		store := newRadixSpillStore(numParts, 0, "")
		defer store.Close()
		reg := newRadixDictRefRegistry(0)
		zc := acquireRadixPhase1ZeroCopyBufs(numParts)
		plan := &radixGroupByPlan{
			shape:               radixShapeInt64String,
			countStarOnly:       true,
			packHashMask:        true,
			preAggBit:           1 << 2,
			keyOffset:           8,
			supportsLocalPreAgg: true,
			aggs:                []radixAggSpec{{op: AggCountStar}},
		}
		lp := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, -1)
		w := &radixPhase1Worker{
			zcMeta:      zc,
			zeroCopy:    true,
			maxSlab:     radixMemSlabTinyBytes,
			bufs:        zc.bufs,
			counts:      zc.counts,
			flushes:     zc.flushes,
			dictReg:     reg,
			localPreAgg: lp,
		}
		defer w.release()

		done, _, _, err := tryLocalPreAggDenseI64DictCountStar(
			ctx, k0s, codes, sc, uint32(len(dictVals)), batchRows, w, store, shift, -1, false, nil, false,
		)
		if err != nil {
			t.Fatalf("tryLocalPreAggDenseI64DictCountStar: %v", err)
		}
		if !done {
			t.Fatalf("expected 1.5x collapse stream to stay in pre-agg without bailing")
		}
		if lp.disabled || lp.partSkipLeft != 0 {
			t.Fatalf("expected 1.5x collapse stream to keep pre-agg active: disabled=%v partSkipLeft=%d", lp.disabled, lp.partSkipLeft)
		}
	})

	t.Run("Unit_LowCardStaysInPreAggWithoutBailout", func(t *testing.T) {
		const (
			numParts  = 256
			shift     = 64 - 8
			batchRows = 8000
		)
		// 1500 distinct keys over 8000 rows -> ~5.3x collapse (unique/rows ~= 0.19 <= 0.45).
		// Must stay in local pre-agg through earlyCheck=256 AND midCheck=1024 without bailing!
		k0s := make([]int64, batchRows)
		codes := make([]uint32, batchRows)
		for i := 0; i < batchRows; i++ {
			id := int64(i % 1500)
			if i < 4000 {
				// Mix early repetition so both earlyCheck and midCheck see >= 3x collapse.
				id = int64((i / 4) % 1500)
				if i%4 == 1 {
					id = int64(((i / 4) + 1) % 1500)
				}
			}
			k0s[i] = id
			codes[i] = uint32(id % int64(len(dictVals)))
		}
		store := newRadixSpillStore(numParts, 0, "")
		defer store.Close()
		reg := newRadixDictRefRegistry(0)
		zc := acquireRadixPhase1ZeroCopyBufs(numParts)
		plan := &radixGroupByPlan{
			shape:               radixShapeInt64String,
			countStarOnly:       true,
			packHashMask:        true,
			preAggBit:           1 << 2,
			keyOffset:           8,
			supportsLocalPreAgg: true,
			aggs:                []radixAggSpec{{op: AggCountStar}},
		}
		lp := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, -1)
		w := &radixPhase1Worker{
			zcMeta:      zc,
			zeroCopy:    true,
			maxSlab:     radixMemSlabTinyBytes,
			bufs:        zc.bufs,
			counts:      zc.counts,
			flushes:     zc.flushes,
			dictReg:     reg,
			localPreAgg: lp,
		}
		defer w.release()

		done, _, _, err := tryLocalPreAggDenseI64DictCountStar(
			ctx, k0s, codes, sc, uint32(len(dictVals)), batchRows, w, store, shift, -1, false, nil, false,
		)
		if err != nil {
			t.Fatalf("tryLocalPreAggDenseI64DictCountStar: %v", err)
		}
		if !done {
			t.Fatalf("expected low-cardinality stream to complete in pre-agg without bailing")
		}
		if lp.disabled || lp.partSkipLeft != 0 {
			t.Fatalf("expected low-cardinality stream to keep pre-agg active: disabled=%v partSkipLeft=%d", lp.disabled, lp.partSkipLeft)
		}
	})

	// End-to-end parity across Q16 & Q18 shapes: low-card, 1.5x medium-high-card, and high-card.
	for _, tc := range []struct {
		name      string
		numRows   int
		mode      string // "low", "mid_bail", "high_bail"
	}{
		{"LowCardCollapse", 9000, "low"},
		{"MidCheckBailout_1_5x", 10000, "mid_bail"},
		{"HighCardBailout_NearUnique", 9000, "high_bail"},
	} {
		t.Run("EndToEnd_"+tc.name, func(t *testing.T) {
			rows := make([]map[string]any, tc.numRows)
			for i := 0; i < tc.numRows; i++ {
				var uid int64
				var sp string
				var minute int
				switch tc.mode {
				case "low":
					uid = int64(i % 120)
					minute = i % 10
					sp = dictVals[i%30]
				case "mid_bail":
					grp := i / 3
					if i%3 == 1 {
						uid = int64(grp*2 + 1)
					} else {
						uid = int64(grp * 2)
					}
					minute = int(uid % 60)
					sp = dictVals[int(uid)%len(dictVals)]
				case "high_bail":
					uid = int64(1_000_000 + i)
					if i%25 == 0 && i > 0 {
						uid = int64(1_000_000 + i - 1)
					}
					minute = i % 60
					sp = dictVals[i%len(dictVals)]
				}
				rows[i] = map[string]any{
					"UserID":       uid,
					"EventTime":    fmt.Sprintf("2013-07-15 10:%02d:%02d", minute, i%60),
					"SearchPhrase": sp,
				}
			}
			fx := openCB4TestFixture(t, rows)
			defer fx.close()

			plans := []struct {
				label string
				plan  QueryPlan
			}{
				{
					label: "Q16_I64Str",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{
							{Expr: Field("c"), Desc: true},
							{Expr: Field("UserID"), Desc: false},
							{Expr: Field("SearchPhrase"), Desc: false},
						},
						Limit: 25,
					},
				},
				{
					label: "Q18_I64ExtractStr",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{
							{Expr: Field("c"), Desc: true},
							{Expr: Field("UserID"), Desc: false},
							{Expr: Field("m"), Desc: false},
							{Expr: Field("SearchPhrase"), Desc: false},
						},
						Limit: 25,
					},
				},
			}
			for _, p := range plans {
				opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
				got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, p.plan, opts, false)
				if !tel.usedRadix {
					t.Fatalf("%s/%s: expected radix path", tc.name, p.label)
				}
				want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, p.plan, opts, true)
				assertRowsExactMatch(t, tc.name+"_"+p.label, got, want, true)
			}
		})
	}
}

func BenchmarkWriteRadixWords_2To5(b *testing.B) {
	var dst [64]byte
	words := []uint64{
		0x0102030405060708,
		0x1112131415161718,
		0x2122232425262728,
		0x3132333435363738,
		0x4142434445464748,
	}
	for _, wLen := range []int{2, 3, 4, 5} {
		sub := words[:wLen]
		b.Run(fmt.Sprintf("words=%d", wLen), func(b *testing.B) {
			var sink uint64
			for i := 0; i < b.N; i++ {
				writeRadixWords(dst[:], 0, sub)
				sink += uint64(dst[0])
			}
			if sink == math.MaxUint64 {
				b.Fatal(sink)
			}
		})
	}
}
