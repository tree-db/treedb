package collections

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func buildFlatDictForW14Test(entries []string) ([]byte, []uint32) {
	total := 0
	for _, s := range entries {
		total += len(s)
	}
	var arena []byte
	if total > 0 {
		arena = make([]byte, 0, total)
	}
	offsets := make([]uint32, len(entries)+1)
	for i, s := range entries {
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[len(entries)] = uint32(len(arena))
	return arena, offsets
}

func snapshotFlatDictStrings(arena []byte, offsets []uint32) []string {
	if len(offsets) <= 1 {
		return nil
	}
	out := make([]string, len(offsets)-1)
	for i := 0; i < len(offsets)-1; i++ {
		out[i] = string(arena[offsets[i]:offsets[i+1]])
	}
	return out
}

func TestIsFlatDictSorted_EdgeCases(t *testing.T) {
	// Empty / nil offsets are vacuously sorted.
	if !isFlatDictSorted(nil, nil) {
		t.Fatalf("nil offsets: expected sorted=true")
	}
	if !isFlatDictSorted(nil, []uint32{}) {
		t.Fatalf("empty offsets: expected sorted=true")
	}
	if !isFlatDictSorted(nil, []uint32{0}) {
		t.Fatalf("len-1 offsets: expected sorted=true")
	}

	cases := []struct {
		name    string
		entries []string
		want    bool
	}{
		{name: "single_empty", entries: []string{""}, want: true},
		{name: "single_nonempty", entries: []string{"only"}, want: true},
		{name: "all_empty", entries: []string{"", "", ""}, want: true},
		{name: "ascending_ascii", entries: []string{"", "a", "aa", "ab", "b", "z"}, want: true},
		{name: "duplicates_non_decreasing", entries: []string{"", "", "alpha", "alpha", "beta", "beta"}, want: true},
		{name: "ascending_utf8_and_raw_bytes", entries: []string{"\x00", "A", "a", "café", "\x7f", "\x80", "é", "\xff"}, want: true},
		{name: "unsorted_start", entries: []string{"b", "a", "c"}, want: false},
		{name: "unsorted_middle", entries: []string{"a", "d", "c", "e"}, want: false},
		{name: "unsorted_end", entries: []string{"a", "b", "c", "b"}, want: false},
		{name: "empty_after_nonempty", entries: []string{"a", ""}, want: false},
		{name: "raw_byte_inversion", entries: []string{"\x80", "\x7f"}, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arena, offsets := buildFlatDictForW14Test(tc.entries)
			if got := isFlatDictSorted(arena, offsets); got != tc.want {
				t.Fatalf("isFlatDictSorted(%q)=%v want %v", tc.entries, got, tc.want)
			}
			offs64 := make([]uint64, len(offsets))
			for i, o := range offsets {
				offs64[i] = uint64(o)
			}
			if got := isFlatDictSorted64(arena, offs64); got != tc.want {
				t.Fatalf("isFlatDictSorted64(%q)=%v want %v", tc.entries, got, tc.want)
			}

			// Verify columnBlockCachedDict constructors agree (flat, fallbackValuesByCode, and upgrade).
			cdFlat := newColumnBlockCachedDictFromFlat(arena, offsets, nil, nil, nil)
			if cdFlat.sorted != tc.want {
				t.Fatalf("newColumnBlockCachedDictFromFlat.sorted=%v want %v", cdFlat.sorted, tc.want)
			}
			cdFallback := newColumnBlockCachedDict(tc.entries, nil, nil)
			if cdFallback.sorted != tc.want {
				t.Fatalf("newColumnBlockCachedDict.sorted=%v want %v", cdFallback.sorted, tc.want)
			}
			upgraded := newColumnBlockCachedDictFromExisting(cdFlat, cdFlat.buildForwardMap(), nil)
			if upgraded.sorted != tc.want {
				t.Fatalf("newColumnBlockCachedDictFromExisting.sorted=%v want %v", upgraded.sorted, tc.want)
			}
			if len(cdFlat.dictArena) > 0 && &upgraded.dictArena[0] != &cdFlat.dictArena[0] {
				t.Fatalf("expected upgraded cached dict to reuse dictArena zero-copy")
			}
			if &upgraded.dictOffsets[0] != &cdFlat.dictOffsets[0] {
				t.Fatalf("expected upgraded cached dict to reuse dictOffsets zero-copy")
			}
		})
	}

	// Malformed / out-of-bounds offsets must return false without panicking.
	malformed := []struct {
		name    string
		arena   []byte
		offsets []uint32
	}{
		{name: "single_oob", arena: []byte("ab"), offsets: []uint32{0, 5}},
		{name: "single_decreasing", arena: []byte("ab"), offsets: []uint32{2, 1}},
		{name: "non_monotonic_mid", arena: []byte("abcdef"), offsets: []uint32{0, 3, 2, 6}},
		{name: "tail_oob", arena: []byte("abc"), offsets: []uint32{0, 1, 2, 9}},
	}
	for _, tc := range malformed {
		t.Run("malformed_"+tc.name, func(t *testing.T) {
			if isFlatDictSorted(tc.arena, tc.offsets) {
				t.Fatalf("expected false for malformed offsets %v", tc.offsets)
			}
			offs64 := make([]uint64, len(tc.offsets))
			for i, o := range tc.offsets {
				offs64[i] = uint64(o)
			}
			if isFlatDictSorted64(tc.arena, offs64) {
				t.Fatalf("expected false for malformed uint64 offsets %v", tc.offsets)
			}
		})
	}

	// Cold flat construction audit: zero per-entry allocations or copies.
	entries := make([]string, 1024)
	for i := range entries {
		entries[i] = fmt.Sprintf("https://example.org/item/%06d", i)
	}
	arena, offsets := buildFlatDictForW14Test(entries)
	allocs := testing.AllocsPerRun(50, func() {
		cd := newColumnBlockCachedDictFromFlat(arena, offsets, nil, nil, nil)
		if !cd.sorted || !cd.allASCII || &cd.dictArena[0] != &arena[0] || &cd.dictOffsets[0] != &offsets[0] {
			t.Fatalf("unexpected cold flat dict state")
		}
	})
	if allocs > 1 {
		t.Fatalf("newColumnBlockCachedDictFromFlat allocs=%.1f want <= 1 (zero per-entry allocs)", allocs)
	}
}

func TestProjectedDictMeta_SyntheticSortedUnsortedAndScratchIsolation(t *testing.T) {
	sortedVals := []string{"", "alpha", "beta", "gamma"}
	unsortedVals := []string{"gamma", "alpha", "beta"}

	sortedArena, sortedOffsets := buildFlatDictForW14Test(sortedVals)
	unsortedArena, unsortedOffsets := buildFlatDictForW14Test(unsortedVals)

	cachedSorted := newColumnBlockCachedDictFromFlat(sortedArena, sortedOffsets, nil, nil, nil)
	cachedUnsorted := newColumnBlockCachedDictFromFlat(unsortedArena, unsortedOffsets, nil, nil, nil)

	// Synthetic >4GiB-style cached dict with only dictOffsets64 (no uint32 DictOffsets):
	// DictImmutable MUST be false because DictOffsets is nil.
	offs64Sorted := make([]uint64, len(sortedOffsets))
	for i, o := range sortedOffsets {
		offs64Sorted[i] = uint64(o)
	}
	cached64Sorted := &columnBlockCachedDict{
		dictArena:     sortedArena,
		dictOffsets64: offs64Sorted,
		allASCII:      true,
		sorted:        isFlatDictSorted64(sortedArena, offs64Sorted),
	}

	fwdSorted := map[string]int64{"alpha": 0, "beta": 1, "gamma": 2}
	fwdUnsorted := map[string]int64{"gamma": 0, "alpha": 1, "beta": 2}

	modes := []struct {
		name          string
		skipStr       bool
		skipDictBytes bool
	}{
		{name: "full", skipStr: false, skipDictBytes: false},
		{name: "skip_str", skipStr: true, skipDictBytes: false},
		{name: "skip_bytes", skipStr: false, skipDictBytes: true},
		{name: "flat_only", skipStr: true, skipDictBytes: true},
	}

	colCases := []struct {
		name          string
		col           typedColumnAdapterColumn
		wantImmutable bool
		wantSorted    bool
		wantArena     []byte
		wantOffsets   []uint32
	}{
		{
			name:          "cached_sorted",
			col:           typedColumnAdapterColumn{cachedProjectedDict: cachedSorted},
			wantImmutable: true,
			wantSorted:    true,
			wantArena:     cachedSorted.dictArena,
			wantOffsets:   cachedSorted.dictOffsets,
		},
		{
			name:          "cached_unsorted",
			col:           typedColumnAdapterColumn{cachedProjectedDict: cachedUnsorted},
			wantImmutable: true,
			wantSorted:    false,
			wantArena:     cachedUnsorted.dictArena,
			wantOffsets:   cachedUnsorted.dictOffsets,
		},
		{
			name:          "cached_offsets64_only",
			col:           typedColumnAdapterColumn{cachedProjectedDict: cached64Sorted},
			wantImmutable: false,
			wantSorted:    true,
		},
		{
			name:          "uncached_values_by_code_sorted",
			col:           typedColumnAdapterColumn{DictionaryValuesByCode: sortedVals},
			wantImmutable: false,
			wantSorted:    true,
		},
		{
			name:          "uncached_values_by_code_unsorted",
			col:           typedColumnAdapterColumn{DictionaryValuesByCode: unsortedVals},
			wantImmutable: false,
			wantSorted:    false,
		},
		{
			name:          "uncached_forward_map_sorted",
			col:           typedColumnAdapterColumn{Dictionary: fwdSorted},
			wantImmutable: false,
			wantSorted:    true,
		},
		{
			name:          "uncached_forward_map_unsorted",
			col:           typedColumnAdapterColumn{Dictionary: fwdUnsorted},
			wantImmutable: false,
			wantSorted:    false,
		},
	}

	field := TypedStorageField{
		Name:       "s",
		Path:       "s",
		ValueType:  ColumnStoreValueString,
		Dictionary: true,
		Owner:      TypedStorageOwnerColumnPart,
	}

	for _, tc := range colCases {
		for _, m := range modes {
			t.Run(tc.name+"/"+m.name, func(t *testing.T) {
				// 1. populateProjectedDictSlicesWithOptions (part-level projected scan helper)
				_, _, arena, offsets, _, _, immutable, sorted, _, _, ok := populateProjectedDictSlicesWithOptions(
					tc.col, ProjectedColumnSlice{}, m.skipStr, m.skipDictBytes, false, false,
				)
				if !ok {
					t.Fatalf("populateProjectedDictSlicesWithOptions ok=false")
				}
				if immutable != tc.wantImmutable {
					t.Fatalf("populateProjectedDictSlicesWithOptions immutable=%v want %v", immutable, tc.wantImmutable)
				}
				if sorted != tc.wantSorted {
					t.Fatalf("populateProjectedDictSlicesWithOptions sorted=%v want %v", sorted, tc.wantSorted)
				}
				if tc.wantImmutable {
					if len(tc.wantArena) > 0 && &arena[0] != &tc.wantArena[0] {
						t.Fatalf("expected DictArena to alias cached dictArena directly")
					}
					if &offsets[0] != &tc.wantOffsets[0] {
						t.Fatalf("expected DictOffsets to alias cached dictOffsets directly")
					}
				}

				// 2. attachProjectedColumnDictForZeroCopy (zero-copy granule scan helper)
				var colScratch typedColumnProjectedColumnScratch
				var batchScratch typedColumnProjectedBatchScratch
				batchScratch.skipStringDict = m.skipStr
				batchScratch.skipDictBytes = m.skipDictBytes
				colCopy := tc.col
				dst, ok := attachProjectedColumnDictForZeroCopy(&colCopy, field, "s", nil, columnBlockCompactPartKey{}, 0, &colScratch, &batchScratch)
				if !ok {
					t.Fatalf("attachProjectedColumnDictForZeroCopy ok=false")
				}
				if dst.DictImmutable != tc.wantImmutable {
					t.Fatalf("attachProjectedColumnDictForZeroCopy DictImmutable=%v want %v", dst.DictImmutable, tc.wantImmutable)
				}
				if dst.DictSorted != tc.wantSorted {
					t.Fatalf("attachProjectedColumnDictForZeroCopy DictSorted=%v want %v", dst.DictSorted, tc.wantSorted)
				}
				if tc.wantImmutable {
					if len(tc.wantArena) > 0 && &dst.DictArena[0] != &tc.wantArena[0] {
						t.Fatalf("expected zero-copy DictArena to alias cached dictArena directly")
					}
					if &dst.DictOffsets[0] != &tc.wantOffsets[0] {
						t.Fatalf("expected zero-copy DictOffsets to alias cached dictOffsets directly")
					}
				}
			})
		}
	}

	// Verify scratch isolation: passing a prev ProjectedColumnSlice with
	// DictImmutable=true into an uncached populateProjectedDictSlicesWithOptions
	// call MUST NOT overwrite the cached DictArena or DictOffsets.
	origArenaCopy := append([]byte(nil), cachedSorted.dictArena...)
	origOffsetsCopy := append([]uint32(nil), cachedSorted.dictOffsets...)
	prevImmutable := ProjectedColumnSlice{
		DictArena:     cachedSorted.dictArena,
		DictOffsets:   cachedSorted.dictOffsets,
		DictImmutable: true,
		DictSorted:    true,
	}
	uncachedCol := typedColumnAdapterColumn{DictionaryValuesByCode: []string{"zzz", "yyy"}}
	_, _, newArena, newOffsets, _, _, newImm, newSorted, _, _, ok := populateProjectedDictSlicesWithOptions(
		uncachedCol, prevImmutable, true, true, false, false,
	)
	if !ok || newImm || newSorted {
		t.Fatalf("uncached transition: ok=%v imm=%v sorted=%v want true/false/false", ok, newImm, newSorted)
	}
	if !bytes.Equal(cachedSorted.dictArena, origArenaCopy) {
		t.Fatalf("uncached transition mutated immutable cached DictArena: got %q want %q", cachedSorted.dictArena, origArenaCopy)
	}
	for i := range origOffsetsCopy {
		if cachedSorted.dictOffsets[i] != origOffsetsCopy[i] {
			t.Fatalf("uncached transition mutated immutable cached DictOffsets[%d]=%d want %d", i, cachedSorted.dictOffsets[i], origOffsetsCopy[i])
		}
	}
	if &newArena[0] == &cachedSorted.dictArena[0] || &newOffsets[0] == &cachedSorted.dictOffsets[0] {
		t.Fatalf("uncached transition aliased immutable cached DictArena/DictOffsets")
	}
}

func TestProjectedDictMeta_PartAndZeroCopyScans_AllModes(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_tag", Path: "opt_tag", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url":     {ValuesByCode: true},
			"opt_tag": {ValuesByCode: true},
		},
	}

	const totalRows = 96
	rows := make([]typedColumnAdapterRow, totalRows)
	for i := range rows {
		opt := columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
		if i%3 != 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("tag-%02d", i%10)}
		}
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":      {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url":     {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://example.org/p/%03d", i%16)},
				"opt_tag": opt,
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}

	names := []string{"id", "url", "opt_tag"}
	modes := []struct {
		name          string
		skipStr       bool
		skipDictBytes bool
	}{
		{name: "full", skipStr: false, skipDictBytes: false},
		{name: "skip_str", skipStr: true, skipDictBytes: false},
		{name: "skip_bytes", skipStr: false, skipDictBytes: true},
		{name: "flat_only", skipStr: true, skipDictBytes: true},
	}

	for _, perCol := range []bool{false, true} {
		imgOpts := builtPart.imageOptions()
		imgOpts.PerColumnDictionaryBlocks = perCol
		img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
		if err != nil {
			t.Fatalf("BuildColumnPartImage(perCol=%v): %v", perCol, err)
		}

		for _, useCache := range []bool{false, true} {
			var cache *columnBlockCache
			if useCache {
				cache = newColumnBlockCache(16 << 20)
				defer cache.Close()
			}
			pk := i5BlockCachePartKey("/tmp/dict_meta_w14_test", "ns", 11, 0)

			var cachedArenaPtrs [3]*byte
			var cachedOffsetsPtrs [3]*uint32

			for pass := 0; pass < 2; pass++ {
				for _, mode := range modes {
					parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
					if err != nil {
						t.Fatalf("parse: %v", err)
					}
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, useCache); err != nil {
						t.Fatalf("decode dicts: %v", err)
					}
					var scratch typedColumnProjectedBatchScratch
					scratch.skipStringDict = mode.skipStr
					scratch.skipDictBytes = mode.skipDictBytes

					// 1. Part-level projected scan (cached or uncached).
					scanDst := make(map[string][]int64, len(names))
					var scanColNames []string
					batch := ProjectedColumnBatch{
						Rows:     parsed.rowCount,
						Granules: parsed.granuleCount,
						Columns:  make([]ProjectedColumnSlice, len(names)),
					}
					if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
						parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, useCache, &scratch,
					); err != nil {
						t.Fatalf("part decode (perCol=%v cache=%v pass=%d mode=%s): %v", perCol, useCache, pass, mode.name, err)
					}
					if batch.Columns[0].DictImmutable || batch.Columns[0].DictSorted {
						t.Fatalf("int64 column should have DictImmutable=false DictSorted=false")
					}
					for _, ci := range []int{1, 2} {
						col := batch.Columns[ci]
						if col.DictImmutable != useCache {
							t.Fatalf("part decode perCol=%v cache=%v pass=%d mode=%s col=%s: DictImmutable=%v want %v",
								perCol, useCache, pass, mode.name, names[ci], col.DictImmutable, useCache)
						}
						if !col.DictSorted {
							t.Fatalf("part decode perCol=%v cache=%v pass=%d mode=%s col=%s: DictSorted=false want true",
								perCol, useCache, pass, mode.name, names[ci])
						}
						if useCache {
							if cachedArenaPtrs[ci] == nil {
								cachedArenaPtrs[ci] = &col.DictArena[0]
								cachedOffsetsPtrs[ci] = &col.DictOffsets[0]
							} else if &col.DictArena[0] != cachedArenaPtrs[ci] || &col.DictOffsets[0] != cachedOffsetsPtrs[ci] {
								t.Fatalf("part decode expected identical cached DictArena/DictOffsets backing pointers for col=%s", names[ci])
							}
						}
					}

					// 2. Direct non-zero-copy part-level decoder (typedColumnAdapterDecodeProjectedBatchWithMaskOptionsAndSkip)
					//    also receives col.cachedProjectedDict when cache is enabled.
					if err := parsed.part.ensureAttachedColumnPart(); err != nil {
						t.Fatalf("ensureAttachedColumnPart: %v", err)
					}
					directBatch := ProjectedColumnBatch{
						Rows:     parsed.rowCount,
						Granules: parsed.granuleCount,
						Columns:  make([]ProjectedColumnSlice, len(names)),
					}
					if _, _, err := typedColumnAdapterDecodeProjectedBatchWithMaskOptionsAndSkip(
						parsed.part, names, fields, nil, make(map[string][]int64, len(names)), new([]string), nil,
						&directBatch, mode.skipStr, mode.skipDictBytes, false, false,
					); err != nil {
						t.Fatalf("direct part decode: %v", err)
					}
					for _, ci := range []int{1, 2} {
						col := directBatch.Columns[ci]
						if col.DictImmutable != useCache {
							t.Fatalf("direct decode cache=%v mode=%s col=%s: DictImmutable=%v want %v",
								useCache, mode.name, names[ci], col.DictImmutable, useCache)
						}
						if !col.DictSorted {
							t.Fatalf("direct decode cache=%v mode=%s col=%s: DictSorted=false want true",
								useCache, mode.name, names[ci])
						}
						if useCache && (&col.DictArena[0] != cachedArenaPtrs[ci] || &col.DictOffsets[0] != cachedOffsetsPtrs[ci]) {
							t.Fatalf("direct decode did not alias cached DictArena/DictOffsets for col=%s", names[ci])
						}
					}

					if !useCache {
						continue
					}

					// 3. Zero-copy granule scan (without prefilter).
					var zcBatch ProjectedColumnBatch
					zcGranules := 0
					zcRes, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
						parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
						ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
						&zcBatch, cache, pk, true, &scratch, nil, 0,
						func(_ int, b *ProjectedColumnBatch) error {
							zcGranules++
							for _, ci := range []int{1, 2} {
								col := b.Columns[ci]
								if !col.DictImmutable || !col.DictSorted {
									return fmt.Errorf("zc granule %d col=%s: DictImmutable=%v DictSorted=%v", zcGranules, names[ci], col.DictImmutable, col.DictSorted)
								}
								if &col.DictArena[0] != cachedArenaPtrs[ci] || &col.DictOffsets[0] != cachedOffsetsPtrs[ci] {
									return fmt.Errorf("zc granule %d col=%s: DictArena/DictOffsets pointer mismatch", zcGranules, names[ci])
								}
							}
							return nil
						},
					)
					if err != nil || !zcRes.used || zcGranules != 3 {
						t.Fatalf("ZeroCopyGranules (mode=%s): err=%v used=%v granules=%d", mode.name, err, zcRes.used, zcGranules)
					}

					// 4. Zero-copy granule scan with prefilter (exercises attachProjectedColumnDictForZeroCopy
					//    for BOTH prefilter column "url" and payload column "opt_tag").
					preNames := []string{"id", "url"}
					preFields := []TypedStorageField{fields[0], fields[1]}
					payloadNames := []string{"opt_tag"}
					payloadFields := []TypedStorageField{fields[2]}
					preOpts := adapterOpts
					preOpts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
						"url": {ValuesByCode: true},
					}
					payloadOpts := adapterOpts
					payloadOpts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
						"opt_tag": {ValuesByCode: true},
					}
					parsedPre, err := typedColumnAdapterParseProjectedPartMetadata(preOpts, img.Bytes, false)
					if err != nil {
						t.Fatalf("parse pre: %v", err)
					}
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedPre, preOpts, cache, pk, true); err != nil {
						t.Fatalf("decode pre dicts: %v", err)
					}
					var preScratch, payloadScratch typedColumnProjectedBatchScratch
					preScratch.skipStringDict = mode.skipStr
					preScratch.skipDictBytes = mode.skipDictBytes
					payloadScratch.skipStringDict = mode.skipStr
					payloadScratch.skipDictBytes = mode.skipDictBytes
					var zcPreBatch, zcOutBatch ProjectedColumnBatch
					var payloadCols []ProjectedColumnSlice
					preVisited := 0
					outVisited := 0
					zcPreRes, err := typedColumnAdapterScanZeroCopyGranulesWithPreFilter(
						&parsedPre,
						payloadOpts,
						preNames, preFields, nil, nil,
						payloadNames, payloadFields, nil, nil,
						names,
						[]int{0, 1, -1},
						[]int{-1, -1, 0},
						nil,
						parsedPre.rowCount,
						nil,
						ProjectedColumnBatch{Rows: parsedPre.rowCount, Granules: parsedPre.granuleCount},
						&zcPreBatch, &zcOutBatch, &payloadCols,
						cache, pk, true,
						&preScratch, &payloadScratch,
						nil, 0,
						func(_ int, preB *ProjectedColumnBatch) (bool, error) {
							preVisited++
							urlCol := preB.Columns[1]
							if !urlCol.DictImmutable || !urlCol.DictSorted {
								return false, fmt.Errorf("prefilter col url: DictImmutable=%v DictSorted=%v", urlCol.DictImmutable, urlCol.DictSorted)
							}
							if &urlCol.DictArena[0] != cachedArenaPtrs[1] || &urlCol.DictOffsets[0] != cachedOffsetsPtrs[1] {
								return false, fmt.Errorf("prefilter col url: backing pointer mismatch")
							}
							return true, nil
						},
						nil,
						nil,
						nil,
						nil,
						nil,
						func(_ int, outB *ProjectedColumnBatch) error {
							outVisited++
							for _, ci := range []int{1, 2} {
								col := outB.Columns[ci]
								if !col.DictImmutable || !col.DictSorted {
									return fmt.Errorf("prefilter out col %s: DictImmutable=%v DictSorted=%v", names[ci], col.DictImmutable, col.DictSorted)
								}
								if &col.DictArena[0] != cachedArenaPtrs[ci] || &col.DictOffsets[0] != cachedOffsetsPtrs[ci] {
									return fmt.Errorf("prefilter out col %s: backing pointer mismatch", names[ci])
								}
							}
							return nil
						},
					)
					if err != nil || !zcPreRes.used || preVisited != 3 || outVisited != 3 {
						t.Fatalf("ZeroCopyGranulesWithPreFilter (mode=%s): err=%v used=%v pre=%d out=%d", mode.name, err, zcPreRes.used, preVisited, outVisited)
					}

					// Verify ordering between partDictFilter and verifyPayloadData:
					// 1) partDictFilter rejecting the part skips verifyPayloadData and output callback.
					// 2) partDictFilter accepting the part runs verifyPayloadData before borrowing/emitting output.
					for _, accept := range []bool{false, true} {
						verifyCalls := 0
						dictCalls := 0
						ordOut := 0
						verifyErr := fmt.Errorf("injected payload checksum error")
						ordRes, ordErr := typedColumnAdapterScanZeroCopyGranulesWithPreFilter(
							&parsedPre,
							payloadOpts,
							preNames, preFields, nil, nil,
							payloadNames, payloadFields, nil, nil,
							names,
							[]int{0, 1, -1},
							[]int{-1, -1, 0},
							nil,
							parsedPre.rowCount,
							nil,
							ProjectedColumnBatch{Rows: parsedPre.rowCount, Granules: parsedPre.granuleCount},
							&zcPreBatch, &zcOutBatch, &payloadCols,
							cache, pk, true,
							&preScratch, &payloadScratch,
							nil, 0,
							func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
							func(_ int, _, _ uint64, _ int, _ func(string) (ProjectedColumnSlice, bool)) bool {
								dictCalls++
								return accept
							},
							nil,
							nil,
							nil,
							func() error {
								verifyCalls++
								return verifyErr
							},
							func(_ int, _ *ProjectedColumnBatch) error {
								ordOut++
								return nil
							},
						)
						if !ordRes.used || dictCalls != 1 || ordOut != 0 {
							t.Fatalf("ordering(accept=%v mode=%s): used=%v dictCalls=%d out=%d err=%v", accept, mode.name, ordRes.used, dictCalls, ordOut, ordErr)
						}
						if !accept && (ordErr != nil || verifyCalls != 0 || ordRes.anyMatched) {
							t.Fatalf("ordering(reject mode=%s): expected clean prune before verifyPayloadData, got err=%v verifyCalls=%d anyMatched=%v", mode.name, ordErr, verifyCalls, ordRes.anyMatched)
						}
						if accept && (ordErr != verifyErr || verifyCalls != 1) {
							t.Fatalf("ordering(accept mode=%s): expected verifyPayloadData error before output, got err=%v verifyCalls=%d", mode.name, ordErr, verifyCalls)
						}
					}
				}
			}
		}
	}
}

func TestProjectedDictMeta_SliceImmutabilityAcrossBatchesAndRace(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	names := []string{"id", "url"}

	const numParts = 4
	images := make([]typedcolumn.ColumnPartImage, numParts)
	partKeys := make([]columnBlockPartKey, numParts)
	for p := 0; p < numParts; p++ {
		rows := make([]typedColumnAdapterRow, 64)
		for i := range rows {
			rows[i] = typedColumnAdapterRow{
				PrimaryID: int64(p*1000 + i),
				Values: map[string]columnDeclaredValue{
					"id":  {Type: ColumnStoreValueInt64, Present: true, Int64: int64(p*1000 + i)},
					"url": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://part-%02d.example.org/entry/%04d", p, i%12)},
				},
			}
		}
		built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
		if err != nil {
			t.Fatalf("build part %d: %v", p, err)
		}
		imgOpts := built.imageOptions()
		imgOpts.PerColumnDictionaryBlocks = true
		img, err := typedcolumn.BuildColumnPartImage(built.Part, imgOpts)
		if err != nil {
			t.Fatalf("build image %d: %v", p, err)
		}
		images[p] = img
		partKeys[p] = i5BlockCachePartKey("/tmp/dict_immutability_w14", "ns", uint32(p+1), 0)
	}

	// 1. Sequential multi-part scan reusing the SAME batch and scratch across all
	//    parts with cache enabled: retained (DictArena, DictOffsets) from earlier
	//    batches MUST remain byte-for-byte intact after subsequent cached AND
	//    uncached decodes on the same worker buffers.
	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()

	type retainedDict struct {
		partIdx int
		arena   []byte
		offsets []uint32
		want    []string
	}
	var retained []retainedDict

	var sharedScratch typedColumnProjectedBatchScratch
	sharedScratch.skipStringDict = true
	sharedScratch.skipDictBytes = true
	sharedBatch := ProjectedColumnBatch{
		Columns: make([]ProjectedColumnSlice, len(names)),
	}
	scanDst := make(map[string][]int64, len(names))
	var scanColNames []string

	for p := 0; p < numParts; p++ {
		parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, images[p].Bytes, false)
		if err != nil {
			t.Fatalf("parse part %d: %v", p, err)
		}
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, partKeys[p], true); err != nil {
			t.Fatalf("decode dicts part %d: %v", p, err)
		}
		sharedBatch.Rows = parsed.rowCount
		sharedBatch.Granules = parsed.granuleCount
		if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
			parsed.part, names, fields, scanDst, &scanColNames, nil, &sharedBatch, cache, partKeys[p], true, &sharedScratch,
		); err != nil {
			t.Fatalf("decode part %d: %v", p, err)
		}
		urlCol := sharedBatch.Columns[1]
		if !urlCol.DictImmutable || !urlCol.DictSorted {
			t.Fatalf("part %d: DictImmutable=%v DictSorted=%v want true/true", p, urlCol.DictImmutable, urlCol.DictSorted)
		}
		retained = append(retained, retainedDict{
			partIdx: p,
			arena:   urlCol.DictArena,
			offsets: urlCol.DictOffsets,
			want:    snapshotFlatDictStrings(urlCol.DictArena, urlCol.DictOffsets),
		})
	}

	// Now run an uncached decode into the SAME sharedBatch + sharedScratch to
	// ensure the transition neither claims DictImmutable nor corrupts retained slices.
	for p := 0; p < numParts; p++ {
		parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, images[p].Bytes, false)
		if err != nil {
			t.Fatalf("parse uncached part %d: %v", p, err)
		}
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, nil, partKeys[p], false); err != nil {
			t.Fatalf("decode uncached dicts part %d: %v", p, err)
		}
		sharedBatch.Rows = parsed.rowCount
		sharedBatch.Granules = parsed.granuleCount
		if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
			parsed.part, names, fields, scanDst, &scanColNames, nil, &sharedBatch, nil, partKeys[p], false, &sharedScratch,
		); err != nil {
			t.Fatalf("decode uncached part %d: %v", p, err)
		}
		urlCol := sharedBatch.Columns[1]
		if urlCol.DictImmutable {
			t.Fatalf("uncached part %d: expected DictImmutable=false", p)
		}
		if !urlCol.DictSorted {
			t.Fatalf("uncached part %d: expected DictSorted=true", p)
		}
	}

	// Re-read every retained (DictArena, DictOffsets) from the cached passes and
	// verify zero corruption across all subsequent batches.
	for _, r := range retained {
		got := snapshotFlatDictStrings(r.arena, r.offsets)
		if len(got) != len(r.want) {
			t.Fatalf("retained part %d len=%d want %d", r.partIdx, len(got), len(r.want))
		}
		for i := range r.want {
			if got[i] != r.want[i] {
				t.Fatalf("retained part %d entry %d mutated: got %q want %q", r.partIdx, i, got[i], r.want[i])
			}
		}
	}

	// 2. Concurrent -race stress test: multiple goroutines simultaneously scan
	//    all parts (part-level + zero-copy granule + Forward upgrade) while
	//    retaining and reading immutable (DictArena, DictOffsets) references.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			var scratch typedColumnProjectedBatchScratch
			scratch.skipStringDict = gid%2 == 0
			scratch.skipDictBytes = gid%3 != 0
			var zcBatch ProjectedColumnBatch
			batch := ProjectedColumnBatch{Columns: make([]ProjectedColumnSlice, len(names))}
			localScanDst := make(map[string][]int64, len(names))
			var localColNames []string
			var localRetained []retainedDict

			for iter := 0; iter < 4; iter++ {
				p := (gid + iter) % numParts
				opts := adapterOpts
				if (gid+iter)%3 == 0 {
					opts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
						"url": {ValuesByCode: true, Forward: true},
					}
				}
				parsed, err := typedColumnAdapterParseProjectedPartMetadata(opts, images[p].Bytes, false)
				if err != nil {
					errCh <- err
					return
				}
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, opts, cache, partKeys[p], true); err != nil {
					errCh <- err
					return
				}
				if (gid+iter)%2 == 0 {
					batch.Rows = parsed.rowCount
					batch.Granules = parsed.granuleCount
					if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(
						parsed.part, names, fields, localScanDst, &localColNames, nil, &batch, cache, partKeys[p], true, &scratch,
					); err != nil {
						errCh <- err
						return
					}
					u := batch.Columns[1]
					if !u.DictImmutable || !u.DictSorted {
						errCh <- fmt.Errorf("goroutine %d part %d: imm=%v sorted=%v", gid, p, u.DictImmutable, u.DictSorted)
						return
					}
					localRetained = append(localRetained, retainedDict{
						partIdx: p,
						arena:   u.DictArena,
						offsets: u.DictOffsets,
						want:    snapshotFlatDictStrings(u.DictArena, u.DictOffsets),
					})
				} else {
					res, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
						parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
						ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
						&zcBatch, cache, partKeys[p], true, &scratch, nil, gid,
						func(_ int, b *ProjectedColumnBatch) error {
							u := b.Columns[1]
							if !u.DictImmutable || !u.DictSorted {
								return fmt.Errorf("zc goroutine %d part %d: imm=%v sorted=%v", gid, p, u.DictImmutable, u.DictSorted)
							}
							localRetained = append(localRetained, retainedDict{
								partIdx: p,
								arena:   u.DictArena,
								offsets: u.DictOffsets,
								want:    snapshotFlatDictStrings(u.DictArena, u.DictOffsets),
							})
							return nil
						},
					)
					if err != nil || !res.used {
						errCh <- fmt.Errorf("zc goroutine %d part %d: err=%v used=%v", gid, p, err, res.used)
						return
					}
				}
			}

			for _, r := range localRetained {
				got := snapshotFlatDictStrings(r.arena, r.offsets)
				if len(got) != len(r.want) {
					errCh <- fmt.Errorf("goroutine %d retained part %d len mismatch", gid, r.partIdx)
					return
				}
				for i := range r.want {
					if got[i] != r.want[i] {
						errCh <- fmt.Errorf("goroutine %d retained part %d[%d]=%q want %q", gid, r.partIdx, i, got[i], r.want[i])
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent race check failed: %v", err)
	}
}

func TestZeroCopyPreFilter_GranuleDictColFilterSkipsNonFilterPayload(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_tag", Path: "opt_tag", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url":     {ValuesByCode: true},
			"opt_tag": {ValuesByCode: true},
		},
	}
	const totalRows = 64
	rows := make([]typedColumnAdapterRow, totalRows)
	for i := range rows {
		title := fmt.Sprintf("plain-%02d", i)
		if i >= 32 {
			title = fmt.Sprintf("match-%02d", i)
		}
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":      {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url":     {Type: ColumnStoreValueString, Present: true, String: title},
				"opt_tag": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("tag-%02d", i%10)},
			},
		}
	}
	built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := built.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(built.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/granule_dict_filter_w14", "ns", 7, 0)

	preNames := []string{"id"}
	preFields := []TypedStorageField{fields[0]}
	payloadNames := []string{"url", "opt_tag"}
	payloadFields := []TypedStorageField{fields[1], fields[2]}
	names := []string{"id", "url", "opt_tag"}
	preOpts := adapterOpts
	preOpts.DictionaryModes = nil
	payloadOpts := adapterOpts
	payloadOpts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
		"url":     {ValuesByCode: true},
		"opt_tag": {ValuesByCode: true},
	}

	parsedPre, err := typedColumnAdapterParseProjectedPartMetadata(preOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse pre: %v", err)
	}
	var preScratch, payloadScratch typedColumnProjectedBatchScratch
	var zcPreBatch, zcOutBatch ProjectedColumnBatch
	var payloadCols []ProjectedColumnSlice
	dictCalls := 0
	outVisited := 0
	var verifyOrder []string
	res, err := typedColumnAdapterScanZeroCopyGranulesWithPreFilter(
		&parsedPre,
		payloadOpts,
		preNames, preFields, nil, nil,
		payloadNames, payloadFields, nil, nil,
		names,
		[]int{0, -1, -1},
		[]int{-1, 0, 1},
		nil,
		parsedPre.rowCount,
		nil,
		ProjectedColumnBatch{Rows: parsedPre.rowCount, Granules: parsedPre.granuleCount},
		&zcPreBatch, &zcOutBatch, &payloadCols,
		cache, pk, true,
		&preScratch, &payloadScratch,
		nil, 0,
		func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
		func(_ int, _, _ uint64, _ int, _ func(string) (ProjectedColumnSlice, bool)) bool { return true },
		[]string{"url"},
		func(_ int, _, _ uint64, _ int, col *ProjectedColumnSlice, _ []bool) bool {
			if col == nil || col.Name != "url" {
				t.Errorf("expected granule filter column url, got %+v", col)
				return true
			}
			dictCalls++
			verifyOrder = append(verifyOrder, fmt.Sprintf("filter:%d", dictCalls))
			return dictCalls > 1 // reject granule 0, accept granule 1
		},
		func(idx int) error {
			verifyOrder = append(verifyOrder, fmt.Sprintf("verifyCol:%d", idx))
			return nil
		},
		func() error {
			verifyOrder = append(verifyOrder, "verifyRemaining")
			return nil
		},
		func(_ int, _ *ProjectedColumnBatch) error {
			outVisited++
			verifyOrder = append(verifyOrder, "out")
			return nil
		},
	)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	wantOrder := "verifyCol:0,filter:1,verifyCol:0,filter:2,verifyRemaining,out"
	if gotOrder := strings.Join(verifyOrder, ","); gotOrder != wantOrder {
		t.Fatalf("unexpected verify/filter order: got=%s want=%s", gotOrder, wantOrder)
	}
	if !res.used || !res.anyMatched || dictCalls != 2 || outVisited != 1 || res.granulesScanned != 1 || res.granulesPruned != 1 || res.preFilterGranulesPruned != 1 {
		t.Fatalf("unexpected scan result: res=%+v dictCalls=%d outVisited=%d", res, dictCalls, outVisited)
	}

	compactPart := cache.internPartKey(pk)
	partHash := hashColumnBlockPartPrefix(compactPart)
	urlColID := cache.internCol("url")
	optColID := cache.internCol("opt_tag")
	if _, ok := cache.getGranuleCompactWithPartHash(partHash, columnBlockCompactKey{part: compactPart, colID: urlColID, granuleIdx: 0, kind: columnBlockCacheKindGranule}); !ok {
		t.Fatal("expected url granule 0 to be cached/decoded for granuleDictColFilter")
	}
	if _, ok := cache.getGranuleCompactWithPartHash(partHash, columnBlockCompactKey{part: compactPart, colID: optColID, granuleIdx: 0, kind: columnBlockCacheKindGranule}); ok {
		t.Fatal("expected opt_tag granule 0 decode to be skipped after url granule 0 rejection")
	}
	if _, ok := cache.getGranuleCompactWithPartHash(partHash, columnBlockCompactKey{part: compactPart, colID: optColID, granuleIdx: 1, kind: columnBlockCacheKindGranule}); !ok {
		t.Fatal("expected opt_tag granule 1 to be cached/decoded after url granule 1 acceptance")
	}
}

func TestZeroCopyPreFilter_PartDictRejectCountsRemainingGranules(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	const totalRows = 64
	rows := make([]typedColumnAdapterRow, totalRows)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":  {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("u-%02d", i)},
			},
		}
	}
	built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := built.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(built.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/part_dict_reject_counts_w14", "ns", 9, 0)

	preOpts := adapterOpts
	preOpts.DictionaryModes = nil
	parsedPre, err := typedColumnAdapterParseProjectedPartMetadata(preOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse pre: %v", err)
	}
	// Block 0 (rows 0..31) invisible, block 1 (rows 32..63) visible and rejected by partDictFilter.
	vis := make([]bool, totalRows)
	for i := 32; i < totalRows; i++ {
		vis[i] = true
	}
	var preScratch, payloadScratch typedColumnProjectedBatchScratch
	var zcPreBatch, zcOutBatch ProjectedColumnBatch
	var payloadCols []ProjectedColumnSlice
	res, err := typedColumnAdapterScanZeroCopyGranulesWithPreFilter(
		&parsedPre,
		adapterOpts,
		[]string{"id"}, []TypedStorageField{fields[0]}, nil, nil,
		[]string{"url"}, []TypedStorageField{fields[1]}, nil, nil,
		[]string{"id", "url"},
		[]int{0, -1},
		[]int{-1, 0},
		nil,
		parsedPre.rowCount,
		vis,
		ProjectedColumnBatch{Rows: parsedPre.rowCount, Granules: parsedPre.granuleCount},
		&zcPreBatch, &zcOutBatch, &payloadCols,
		cache, pk, true,
		&preScratch, &payloadScratch,
		nil, 0,
		func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
		func(_ int, _, _ uint64, _ int, _ func(string) (ProjectedColumnSlice, bool)) bool { return false },
		nil,
		nil,
		nil,
		nil,
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !res.used || res.anyMatched || res.rowsScanned != 32 || res.granulesScanned != 1 || res.granulesPruned != 1 || res.preFilterGranulesPruned != 1 {
		t.Fatalf("unexpected scan stats after block-1 partDictFilter reject: %+v", res)
	}
}
