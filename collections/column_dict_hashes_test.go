package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func TestComputeDictXXH3Hashes_ParityAndEmpty(t *testing.T) {
	// Verify empty string hash constant matches xxh3.Hash(nil) and query.radixHashStrBytes.
	const wantEmpty uint64 = 0x2d06800538d394c2
	if got := xxh3.Hash(nil); got != wantEmpty {
		t.Fatalf("xxh3.Hash(nil) = 0x%x, want 0x%x", got, wantEmpty)
	}
	if columnBlockEmptyDictStringXXH3 != wantEmpty {
		t.Fatalf("columnBlockEmptyDictStringXXH3 = 0x%x, want 0x%x", columnBlockEmptyDictStringXXH3, wantEmpty)
	}

	// Empty / degenerate offset slices return nil.
	if got := computeDictXXH3HashesFlatInto(nil, nil, nil); got != nil {
		t.Fatalf("nil offsets: got %v want nil", got)
	}
	if got := computeDictXXH3HashesFlatInto(nil, []uint32{0}, nil); got != nil {
		t.Fatalf("len-1 offsets: got %v want nil", got)
	}
	if got := computeDictXXH3HashesFlat64Into(nil, nil, nil); got != nil {
		t.Fatalf("nil offsets64: got %v want nil", got)
	}
	if got := computeDictXXH3HashesFlat64Into(nil, []uint64{0}, nil); got != nil {
		t.Fatalf("len-1 offsets64: got %v want nil", got)
	}
	if got := computeDictXXH3HashesBytesSlice(nil); got != nil {
		t.Fatalf("nil dictBytes: got %v want nil", got)
	}

	// All-empty dictionary (arena == nil, multiple empty entries).
	emptyOffsets32 := []uint32{0, 0, 0, 0}
	emptyOffsets64 := []uint64{0, 0, 0, 0}
	for name, got := range map[string][]uint64{
		"flat32": computeDictXXH3HashesFlatInto(nil, emptyOffsets32, nil),
		"flat64": computeDictXXH3HashesFlat64Into(nil, emptyOffsets64, nil),
		"bytes":  computeDictXXH3HashesBytesSlice([][]byte{nil, {}, nil}),
	} {
		if len(got) != 3 {
			t.Fatalf("%s all-empty len=%d want 3", name, len(got))
		}
		for i, h := range got {
			if h != wantEmpty {
				t.Fatalf("%s all-empty[%d]=0x%x want 0x%x", name, i, h, wantEmpty)
			}
		}
	}

	// Mixed ASCII, empty, valid UTF-8 (2/3/4-byte), invalid UTF-8, and long entries.
	entries := []string{
		"",
		"a",
		"https://example.org/search?q=treedb&page=1",
		"",
		"café-日本語-🚀",
		"bad-\xff\xfe-utf8",
		strings.Repeat("x", 300) + "-tail",
		strings.Repeat("🚀", 400),
		"",
	}
	var arena []byte
	offs32 := make([]uint32, len(entries)+1)
	offs64 := make([]uint64, len(entries)+1)
	asBytes := make([][]byte, len(entries))
	for i, s := range entries {
		offs32[i] = uint32(len(arena))
		offs64[i] = uint64(len(arena))
		arena = append(arena, s...)
		if len(s) > 0 {
			asBytes[i] = []byte(s)
		}
	}
	offs32[len(entries)] = uint32(len(arena))
	offs64[len(entries)] = uint64(len(arena))

	dstReuse := make([]uint64, 0, len(entries)+4)
	got32 := computeDictXXH3HashesFlatInto(arena, offs32, dstReuse)
	got64 := computeDictXXH3HashesFlat64Into(arena, offs64, nil)
	gotBytes := computeDictXXH3HashesBytesSlice(asBytes)

	d64 := &columnBlockCachedDict{
		dictArena:     arena,
		dictOffsets64: offs64,
	}
	gotDict64 := d64.getOrBuildXXH3HashesUncached()
	gotDict64Second := d64.getOrBuildXXH3HashesUncached()
	if len(gotDict64) != len(entries) || &gotDict64[0] != &gotDict64Second[0] {
		t.Fatalf("offsets64 dict did not cache/reuse xxh3Hashes backing slice")
	}

	for i, s := range entries {
		want := wantEmpty
		if len(s) > 0 {
			want = xxh3.Hash([]byte(s))
		}
		if got32[i] != want {
			t.Fatalf("flat32[%d] (%q) = 0x%x want 0x%x", i, s, got32[i], want)
		}
		if got64[i] != want {
			t.Fatalf("flat64[%d] (%q) = 0x%x want 0x%x", i, s, got64[i], want)
		}
		if gotBytes[i] != want {
			t.Fatalf("bytes[%d] (%q) = 0x%x want 0x%x", i, s, gotBytes[i], want)
		}
		if gotDict64[i] != want {
			t.Fatalf("dict64[%d] (%q) = 0x%x want 0x%x", i, s, gotDict64[i], want)
		}
	}
}

func TestColumnBlockCache_DictXXH3HashesLazyAndAccounting(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "ascii_col", Path: "ascii_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_col", Path: "utf8_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "invalid_col", Path: "invalid_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "empty_col", Path: "empty_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_col", Path: "opt_col", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"ascii_col":   {ValuesByCode: true},
			"utf8_col":    {ValuesByCode: true},
			"invalid_col": {ValuesByCode: true},
			"empty_col":   {ValuesByCode: true},
			"opt_col":     {ValuesByCode: true},
		},
	}
	utf8Vals := []string{"", "ascii", "café-01", "https://example.org/日本語/🚀", "Москва"}
	invalidVals := []string{"alpha", "bad-\xff-bytes", ""}
	optVals := []string{"", "opt-a", "opt-é"}

	rows := make([]typedColumnAdapterRow, 64)
	for i := range rows {
		opt := columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: optVals[i%len(optVals)]}
		if i%5 == 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, Null: true}
		} else if i%7 == 0 {
			opt = columnDeclaredValue{Type: ColumnStoreValueString, Present: false, Null: true}
		}
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":          {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"ascii_col":   {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.test/item/%03d", i%12)},
				"utf8_col":    {Type: ColumnStoreValueString, Present: true, String: utf8Vals[i%len(utf8Vals)]},
				"invalid_col": {Type: ColumnStoreValueString, Present: true, String: invalidVals[i%len(invalidVals)]},
				"empty_col":   {Type: ColumnStoreValueString, Present: true, String: ""},
				"opt_col":     opt,
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	names := []string{"id", "ascii_col", "utf8_col", "invalid_col", "empty_col", "opt_col"}

	for _, useCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache=%v", useCache), func(t *testing.T) {
			var cache *columnBlockCache
			if useCache {
				cache = newColumnBlockCache(16 << 20)
				defer cache.Close()
			}
			pk := i5BlockCachePartKey("/tmp/dict_hashes_test", "ns", 9, 0)

			decode := func(populateHashes bool) ProjectedColumnBatch {
				parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
				if err != nil {
					t.Fatalf("parse: %v", err)
				}
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, useCache); err != nil {
					t.Fatalf("decode dicts: %v", err)
				}
				var scratch typedColumnProjectedBatchScratch
				scratch.skipStringDict = true
				scratch.skipDictBytes = true
				scratch.populateDictHashes = populateHashes
				scanDst := make(map[string][]int64, len(names))
				var scanColNames []string
				batch := ProjectedColumnBatch{
					Rows:     parsed.rowCount,
					Granules: parsed.granuleCount,
					Columns:  make([]ProjectedColumnSlice, len(names)),
				}
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, useCache, &scratch); err != nil {
					t.Fatalf("decode batch: %v", err)
				}
				return batch
			}

			// 1. PopulateDictHashes=false: DictHashes must be nil on every column.
			b0 := decode(false)
			for ci := range b0.Columns {
				if b0.Columns[ci].DictHashes != nil {
					t.Fatalf("col %s (off): expected DictHashes=nil, got len=%d", b0.Columns[ci].Name, len(b0.Columns[ci].DictHashes))
				}
			}

			var usedBefore int64
			if useCache {
				usedBefore = cache.Stats().UsedBytes
			}

			// 2. PopulateDictHashes=true: DictHashes populated for every dict column (including ASCII, UTF-8, invalid UTF-8, empty-only, nullable).
			b1 := decode(true)
			if b1.Columns[0].DictHashes != nil {
				t.Fatalf("non-dict int64 col must have DictHashes=nil")
			}
			var expectedDelta int64
			for ci := 1; ci < len(b1.Columns); ci++ {
				col := b1.Columns[ci]
				dictN := len(col.DictOffsets) - 1
				if dictN <= 0 {
					t.Fatalf("col %s: expected dictN > 0, got %d", col.Name, dictN)
				}
				if len(col.DictHashes) != dictN {
					t.Fatalf("col %s: len(DictHashes)=%d want %d", col.Name, len(col.DictHashes), dictN)
				}
				expectedDelta += int64(dictN) * 8
				for code := 0; code < dictN; code++ {
					entry := col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]
					want := columnBlockEmptyDictStringXXH3
					if len(entry) > 0 {
						want = xxh3.Hash(entry)
					}
					if col.DictHashes[code] != want {
						t.Fatalf("col %s code=%d (%q): DictHashes=0x%x want 0x%x", col.Name, code, string(entry), col.DictHashes[code], want)
					}
				}
			}

			if useCache {
				usedAfterFirst := cache.Stats().UsedBytes
				if usedAfterFirst-usedBefore != expectedDelta {
					t.Fatalf("cache UsedBytes delta=%d want exact %d (before=%d after=%d)",
						usedAfterFirst-usedBefore, expectedDelta, usedBefore, usedAfterFirst)
				}

				// 3. Second decode reuses identical backing arrays with zero additional cache bytes.
				b2 := decode(true)
				for ci := 1; ci < len(b2.Columns); ci++ {
					if len(b2.Columns[ci].DictHashes) != len(b1.Columns[ci].DictHashes) ||
						&b2.Columns[ci].DictHashes[0] != &b1.Columns[ci].DictHashes[0] {
						t.Fatalf("col %s: second cached decode did not reuse identical DictHashes backing array", b2.Columns[ci].Name)
					}
				}
				if gotUsed := cache.Stats().UsedBytes; gotUsed != usedAfterFirst {
					t.Fatalf("second decode changed cache UsedBytes from %d to %d", usedAfterFirst, gotUsed)
				}

				// 4. PopulateDictHashes=false after warm cache still leaves DictHashes nil.
				b3 := decode(false)
				for ci := range b3.Columns {
					if b3.Columns[ci].DictHashes != nil {
						t.Fatalf("col %s (post-warm off): expected DictHashes=nil, got len=%d", b3.Columns[ci].Name, len(b3.Columns[ci].DictHashes))
					}
				}

				// 5. Invalidation reclaims 100% of accounted bytes (including DictHashes).
				cache.InvalidateRoot("/tmp/dict_hashes_test")
				if gotUsed := cache.Stats().UsedBytes; gotUsed != 0 {
					t.Fatalf("after InvalidateRoot UsedBytes=%d want 0", gotUsed)
				}
			}
		})
	}
}

func TestColumnBlockCache_DictXXH3HashesModeUpgradeAndConcurrency(t *testing.T) {
	vals := make([]string, 256)
	vals[0] = ""
	for i := 1; i < len(vals); i++ {
		vals[i] = fmt.Sprintf("entry-%04d-日本語-%d-🚀", i, i%17)
	}

	// Case A: Tight cache budget fits dict itself, NOT dict + xxh3Hashes (256*8 = 2048 bytes).
	dictTight := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	tightBudget := dictTight.approxBytes + 16
	tightCache := newColumnBlockCache(tightBudget)
	defer tightCache.Close()
	pk := i5BlockCachePartKey("/tmp/tight_dict_hashes", "ns", 1, 0)
	if !tightCache.putDict(pk, "url", columnBlockDictModeValuesByCode, dictTight) {
		t.Fatalf("expected dict to fit in tightCache")
	}
	cpTight := tightCache.internPartKey(pk)
	cidTight := tightCache.internCol("url")
	hashesTight := tightCache.getOrBuildDictXXH3HashesCompact(cpTight, cidTight, dictTight)
	if len(hashesTight) != len(vals) {
		t.Fatalf("tight budget len=%d want %d", len(hashesTight), len(vals))
	}
	for i, s := range vals {
		want := columnBlockEmptyDictStringXXH3
		if len(s) > 0 {
			want = xxh3.Hash([]byte(s))
		}
		if hashesTight[i] != want {
			t.Fatalf("tight hash[%d]=0x%x want 0x%x", i, hashesTight[i], want)
		}
	}
	if st := tightCache.Stats(); st.UsedBytes > tightBudget {
		t.Fatalf("tightCache exceeded budget: used=%d max=%d", st.UsedBytes, tightBudget)
	}
	if gotDict, ok := tightCache.getDict(pk, "url", columnBlockDictModeValuesByCode); !ok || gotDict != dictTight {
		t.Fatalf("tightCache self-evicted dict while attempting xxh3Hashes reservation: ok=%v", ok)
	}
	tightCache.Clear()
	if st := tightCache.Stats(); st.UsedBytes != 0 {
		t.Fatalf("tightCache UsedBytes after Clear=%d want 0", st.UsedBytes)
	}

	// Case B: Mode upgrade propagation BEFORE and AFTER xxh3Hashes build.
	cache := newColumnBlockCache(4 << 20)
	defer cache.Close()
	pkUpgrade := i5BlockCachePartKey("/tmp/upgrade_dict_hashes", "ns", 2, 0)
	baseDict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	if !cache.putDict(pkUpgrade, "url", columnBlockDictModeValuesByCode, baseDict) {
		t.Fatalf("putDict base failed")
	}
	cpUpg := cache.internPartKey(pkUpgrade)
	cidUpg := cache.internCol("url")

	// Build xxh3Hashes on baseDict first, then upgrade to ValuesByCode|Forward.
	baseHashes := cache.getOrBuildDictXXH3HashesCompact(cpUpg, cidUpg, baseDict)
	fwd := baseDict.buildForwardMap()
	upgraded := newColumnBlockCachedDictFromExisting(baseDict, fwd, nil)
	if p := upgraded.xxh3Hashes.Load(); p == nil || &(*p)[0] != &baseHashes[0] {
		t.Fatalf("mode upgrade did not propagate xxh3Hashes backing pointer")
	}
	upgradedWithoutHashes := newColumnBlockCachedDictFromFlat(baseDict.dictArena, baseDict.dictOffsets, nil, fwd, nil)
	if upgraded.approxBytes != upgradedWithoutHashes.approxBytes+int64(len(vals))*8 {
		t.Fatalf("upgraded approxBytes=%d want %d", upgraded.approxBytes, upgradedWithoutHashes.approxBytes+int64(len(vals))*8)
	}
	if !cache.putDict(pkUpgrade, "url", columnBlockDictModeValuesByCode|columnBlockDictModeForward, upgraded) {
		t.Fatalf("putDict upgraded failed")
	}
	usedBeforeUpgradedLookup := cache.Stats().UsedBytes
	gotUpgradedHashes := cache.getOrBuildDictXXH3HashesCompact(cpUpg, cidUpg, upgraded)
	if &gotUpgradedHashes[0] != &baseHashes[0] {
		t.Fatalf("upgraded getOrBuildDictXXH3HashesCompact returned different backing slice")
	}
	if cache.Stats().UsedBytes != usedBeforeUpgradedLookup {
		t.Fatalf("upgraded lookup double-charged cache bytes: before=%d after=%d", usedBeforeUpgradedLookup, cache.Stats().UsedBytes)
	}

	// Now test lazy build directly on an already-upgraded dict (without pre-built hashes).
	pkUpgrade2 := i5BlockCachePartKey("/tmp/upgrade_dict_hashes", "ns", 3, 0)
	base2 := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	upgraded2 := newColumnBlockCachedDictFromExisting(base2, base2.buildForwardMap(), nil)
	if !cache.putDict(pkUpgrade2, "url", columnBlockDictModeValuesByCode|columnBlockDictModeForward, upgraded2) {
		t.Fatalf("putDict upgraded2 failed")
	}
	usedBeforeLazy := cache.Stats().UsedBytes
	cpUpg2 := cache.internPartKey(pkUpgrade2)
	lazyHashes := cache.getOrBuildDictXXH3HashesCompact(cpUpg2, cidUpg, upgraded2)
	if len(lazyHashes) != len(vals) {
		t.Fatalf("upgraded2 lazy hashes len=%d want %d", len(lazyHashes), len(vals))
	}
	if delta := cache.Stats().UsedBytes - usedBeforeLazy; delta != int64(len(vals))*8 {
		t.Fatalf("upgraded2 lazy UsedBytes delta=%d want %d", delta, int64(len(vals))*8)
	}
	cache.Clear()
	if got := cache.Stats().UsedBytes; got != 0 {
		t.Fatalf("UsedBytes after upgrade Clear=%d want 0", got)
	}

	// Case C: Concurrent 16-goroutine race test on cached + uncached CAS publish.
	dictConc := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	if !cache.putDict(pk, "url", columnBlockDictModeValuesByCode, dictConc) {
		t.Fatalf("putDict concurrent failed")
	}
	cpConc := cache.internPartKey(pk)
	cidConc := cache.internCol("url")
	baseUsed := cache.Stats().UsedBytes

	var wg sync.WaitGroup
	results := make([][]uint64, 16)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			results[id] = cache.getOrBuildDictXXH3HashesCompact(cpConc, cidConc, dictConc)
		}(g)
	}
	wg.Wait()

	for g := 0; g < 16; g++ {
		if len(results[g]) != len(vals) || &results[g][0] != &results[0][0] {
			t.Fatalf("cached concurrent goroutine %d got different backing slice", g)
		}
	}
	if delta := cache.Stats().UsedBytes - baseUsed; delta != int64(len(vals))*8 {
		t.Fatalf("concurrent UsedBytes delta=%d want exact %d", delta, int64(len(vals))*8)
	}
	cache.Clear()
	if got := cache.Stats().UsedBytes; got != 0 {
		t.Fatalf("UsedBytes after concurrent Clear=%d want 0", got)
	}

	dictUncached := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	uncachedResults := make([][]uint64, 16)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			uncachedResults[id] = dictUncached.getOrBuildXXH3HashesUncached()
		}(g)
	}
	wg.Wait()
	for g := 0; g < 16; g++ {
		if len(uncachedResults[g]) != len(vals) || &uncachedResults[g][0] != &uncachedResults[0][0] {
			t.Fatalf("uncached concurrent goroutine %d got different backing slice", g)
		}
	}
}

func openDictHashesTestCollection(t testing.TB, name string, numParts, rowsPerPart, dictCard int) (*Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() {
		_ = d.Close()
		cleanup()
	}

	mgr := NewCollectionManager(d)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"sort_key": [{"column": "event_date"}, {"column": "counter_id"}],
			"columns": [
				{"name": "counter_id", "path": "counter_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "event_date", "path": "event_date", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "opt_tag", "path": "opt_tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		done()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		done()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		done()
		t.Fatalf("OpenCollection: %v", err)
	}

	if dictCard < 4 {
		dictCard = 4
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			counterID := int64((i % 256) + 1)
			if i < 32 {
				counterID = 999999
			}
			day := i / 4096
			eventDate := fmt.Sprintf("2013-07-%02d", day+1)
			var url string
			switch code := i % dictCard; code {
			case 0:
				url = ""
			case 1:
				url = fmt.Sprintf("https://example.org/p%02d/日本語/item-%05d?q=🚀", p, code)
			default:
				url = fmt.Sprintf("https://example.org/p%02d/d%02d/item-%05d/path/segment", p, day, code)
			}
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			switch i % 7 {
			case 0:
				docs[i] = []byte(fmt.Sprintf(
					`{"counter_id":%d,"event_date":%q,"url":%q,"opt_tag":null}`,
					counterID, eventDate, url,
				))
			case 1:
				docs[i] = []byte(fmt.Sprintf(
					`{"counter_id":%d,"event_date":%q,"url":%q}`,
					counterID, eventDate, url,
				))
			default:
				optTag := fmt.Sprintf("tag-%02d-%s", i%16, []string{"", "ascii", "café"}[i%3])
				docs[i] = []byte(fmt.Sprintf(
					`{"counter_id":%d,"event_date":%q,"url":%q,"opt_tag":%q}`,
					counterID, eventDate, url, optTag,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			done()
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, done
}

func verifyProjectedColumnDictHashes(col ProjectedColumnSlice, wantPopulated bool) error {
	dictN := 0
	if len(col.DictOffsets) > 1 {
		dictN = len(col.DictOffsets) - 1
	} else if len(col.DictBytes) > 0 {
		dictN = len(col.DictBytes)
	} else if len(col.Dict) > 0 {
		dictN = len(col.Dict)
	}
	if dictN == 0 {
		if col.DictHashes != nil {
			return fmt.Errorf("col %s has no dict but DictHashes len=%d", col.Name, len(col.DictHashes))
		}
		return nil
	}
	if !wantPopulated {
		if col.DictHashes != nil {
			return fmt.Errorf("col %s expected DictHashes=nil when PopulateDictHashes=false, got len=%d", col.Name, len(col.DictHashes))
		}
		return nil
	}
	if len(col.DictHashes) != dictN {
		return fmt.Errorf("col %s len(DictHashes)=%d want %d", col.Name, len(col.DictHashes), dictN)
	}
	for code := 0; code < dictN; code++ {
		var entry []byte
		if len(col.DictOffsets) > 1 {
			entry = col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]
		} else if len(col.DictBytes) > 0 {
			entry = col.DictBytes[code]
		} else {
			entry = []byte(col.Dict[code])
		}
		want := columnBlockEmptyDictStringXXH3
		if len(entry) > 0 {
			want = xxh3.Hash(entry)
		}
		if col.DictHashes[code] != want {
			return fmt.Errorf("col %s code=%d (%q): DictHashes=0x%x want 0x%x", col.Name, code, string(entry), col.DictHashes[code], want)
		}
	}
	return nil
}

func TestScanProjectedColumnsParallel_PopulateDictHashesAllModes(t *testing.T) {
	// 4 parts x 16384 rows (2 granules/part).
	col, cleanup := openDictHashesTestCollection(t, "dict_hashes_modes", 4, 16384, 128)
	defer cleanup()

	cols := []string{"counter_id", "event_date", "url", "opt_tag"}
	type dictMatCombo struct {
		name          string
		skipStr       bool
		skipDictBytes bool
	}
	combos := []dictMatCombo{
		{name: "all_mat", skipStr: false, skipDictBytes: false},
		{name: "skip_str", skipStr: true, skipDictBytes: false},
		{name: "skip_bytes", skipStr: false, skipDictBytes: true},
		{name: "flat_only", skipStr: true, skipDictBytes: true},
	}

	for _, useCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("cache=%v", useCache), func(t *testing.T) {
			var cache *columnBlockCache
			var restore func()
			if useCache {
				cache = newColumnBlockCache(32 << 20)
				restore = setGlobalColumnBlockCacheForTest(cache)
			} else {
				restore = setGlobalColumnBlockCacheForTest(nil)
			}
			defer func() {
				restore()
				if cache != nil {
					cache.Close()
				}
			}()

			for _, popHashes := range []bool{false, true} {
				for _, combo := range combos {
					// 1. Standard part-level scan.
					var sawBatches atomic.Int64
					_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
						Workers:                       2,
						SkipStringDictMaterialization: combo.skipStr,
						SkipDictBytesMaterialization:  combo.skipDictBytes,
						PopulateDictHashes:            popHashes,
					}, func(_ int, batch *ProjectedColumnBatch) error {
						sawBatches.Add(1)
						for _, c := range batch.Columns {
							if err := verifyProjectedColumnDictHashes(c, popHashes); err != nil {
								return fmt.Errorf("part-scan(%s,pop=%v): %w", combo.name, popHashes, err)
							}
						}
						return nil
					})
					if err != nil {
						t.Fatalf("part-scan(%s,pop=%v): %v", combo.name, popHashes, err)
					}
					if sawBatches.Load() != 4 {
						t.Fatalf("part-scan(%s,pop=%v): sawBatches=%d want 4", combo.name, popHashes, sawBatches.Load())
					}

					// 2. ZeroCopyGranules scan.
					sawBatches.Store(0)
					_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
						Workers:                       2,
						SkipStringDictMaterialization: combo.skipStr,
						SkipDictBytesMaterialization:  combo.skipDictBytes,
						PopulateDictHashes:            popHashes,
						ZeroCopyGranules:              true,
					}, func(_ int, batch *ProjectedColumnBatch) error {
						sawBatches.Add(1)
						for _, c := range batch.Columns {
							if err := verifyProjectedColumnDictHashes(c, popHashes); err != nil {
								return fmt.Errorf("zcg(%s,pop=%v): %w", combo.name, popHashes, err)
							}
						}
						return nil
					})
					if err != nil {
						t.Fatalf("zcg(%s,pop=%v): %v", combo.name, popHashes, err)
					}
					if sawBatches.Load() == 0 {
						t.Fatalf("zcg(%s,pop=%v): expected batches > 0", combo.name, popHashes)
					}

					// 3. PreFilter (with both prefilter dict col event_date and payload dict cols url/opt_tag, keeping only granule 0).
					sawBatches.Store(0)
					_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
						Workers:                       2,
						SkipStringDictMaterialization: combo.skipStr,
						SkipDictBytesMaterialization:  combo.skipDictBytes,
						PopulateDictHashes:            popHashes,
						PreFilterColumns:              []string{"counter_id", "event_date"},
						PreFilter: func(_ int, pre *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
							for _, c := range pre.Columns {
								if err := verifyProjectedColumnDictHashes(c, popHashes); err != nil {
									return false, fmt.Errorf("prefilter-pre(%s,pop=%v): %w", combo.name, popHashes, err)
								}
							}
							if len(keepGranules) > 1 {
								for g := 1; g < len(keepGranules); g++ {
									keepGranules[g] = false
								}
							}
							return true, nil
						},
					}, func(_ int, batch *ProjectedColumnBatch) error {
						sawBatches.Add(1)
						for _, c := range batch.Columns {
							if err := verifyProjectedColumnDictHashes(c, popHashes); err != nil {
								return fmt.Errorf("prefilter-fn(%s,pop=%v): %w", combo.name, popHashes, err)
							}
						}
						return nil
					})
					if err != nil {
						t.Fatalf("prefilter(%s,pop=%v): %v", combo.name, popHashes, err)
					}
					if sawBatches.Load() != 4 {
						t.Fatalf("prefilter(%s,pop=%v): sawBatches=%d want 4", combo.name, popHashes, sawBatches.Load())
					}

					// 4. PreFilterGranule (zero-copy cached fast path when useCache=true, part-level fallback when useCache=false).
					sawBatches.Store(0)
					_, err = col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
						Workers:                       2,
						SkipStringDictMaterialization: combo.skipStr,
						SkipDictBytesMaterialization:  combo.skipDictBytes,
						PopulateDictHashes:            popHashes,
						PreFilterColumns:              []string{"counter_id", "event_date"},
						PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
							for _, c := range pre.Columns {
								if err := verifyProjectedColumnDictHashes(c, popHashes); err != nil {
									return false, fmt.Errorf("pfg-pre(%s,pop=%v): %w", combo.name, popHashes, err)
								}
							}
							// Keep granules containing counter_id == 999999.
							for _, v := range pre.Columns[0].Int64s {
								if v == 999999 {
									return true, nil
								}
							}
							return false, nil
						},
					}, func(_ int, batch *ProjectedColumnBatch) error {
						sawBatches.Add(1)
						for _, c := range batch.Columns {
							if err := verifyProjectedColumnDictHashes(c, popHashes); err != nil {
								return fmt.Errorf("pfg-fn(%s,pop=%v): %w", combo.name, popHashes, err)
							}
						}
						return nil
					})
					if err != nil {
						t.Fatalf("pfg(%s,pop=%v): %v", combo.name, popHashes, err)
					}
					if sawBatches.Load() != 4 {
						t.Fatalf("pfg(%s,pop=%v): sawBatches=%d want 4", combo.name, popHashes, sawBatches.Load())
					}
				}
			}

			// When cache is active, verify repeated warm ZeroCopyGranules scans reuse identical DictHashes backing pointers.
			if useCache {
				var mu sync.Mutex
				ptrs1 := make(map[[2]uint64]*uint64)
				collect := func(dst map[[2]uint64]*uint64) {
					_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"url"}, ColumnarBatchScanOptions{
						Workers:                       2,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
						PopulateDictHashes:            true,
						ZeroCopyGranules:              true,
					}, func(_ int, batch *ProjectedColumnBatch) error {
						if len(batch.Columns[0].DictHashes) == 0 {
							return fmt.Errorf("expected non-empty DictHashes")
						}
						mu.Lock()
						dst[[2]uint64{batch.Generation, batch.PartID}] = &batch.Columns[0].DictHashes[0]
						mu.Unlock()
						return nil
					})
					if err != nil {
						t.Fatalf("warm collect scan: %v", err)
					}
				}
				collect(ptrs1)
				ptrs2 := make(map[[2]uint64]*uint64)
				collect(ptrs2)
				if len(ptrs1) != 4 || len(ptrs2) != 4 {
					t.Fatalf("expected 4 parts in warm pointer check, got %d / %d", len(ptrs1), len(ptrs2))
				}
				for pk, p1 := range ptrs1 {
					if ptrs2[pk] != p1 {
						t.Fatalf("part %v warm ZCG scan did not reuse cached DictHashes pointer", pk)
					}
				}
			}
		})
	}
}

func TestTypedColumnAdapterDecodeProjectedBatch_SingleGranuleZeroCopyReadOnlySafety(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
		{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_int", Path: "opt_int", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"label": {ValuesByCode: true},
		},
	}
	buildImage := func(seed int64, numRows int) []byte {
		rows := make([]typedColumnAdapterRow, numRows)
		for i := range rows {
			opt := columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: seed*1000 + int64(i)}
			if i%4 == 0 {
				opt = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
			} else if i%7 == 0 {
				opt = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: false, Null: true}
			}
			rows[i] = typedColumnAdapterRow{
				PrimaryID: int64(i),
				Values: map[string]columnDeclaredValue{
					"id":      {Type: ColumnStoreValueInt64, Present: true, Int64: (int64(1) << 40) + seed*10000 + int64(i)},
					"score":   {Type: ColumnStoreValueDouble, Present: true, Double: float64(seed)*100 + float64(i)*0.25},
					"flag":    {Type: ColumnStoreValueBool, Present: true, Bool: (i+int(seed))%2 == 0},
					"label":   {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("part%d-val-%02d", seed, i%8)},
					"opt_int": opt,
				},
			}
		}
		built, err := buildTypedColumnAdapterPart(adapterOpts, rows)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart(seed=%d): %v", seed, err)
		}
		imgOpts := built.imageOptions()
		imgOpts.PerColumnDictionaryBlocks = true
		img, err := typedcolumn.BuildColumnPartImage(built.Part, imgOpts)
		if err != nil {
			t.Fatalf("BuildColumnPartImage(seed=%d): %v", seed, err)
		}
		return img.Bytes
	}

	// Part 1 has 2 granules (64 rows); keeping only granule 1 exercises single-surviving-granule borrowing.
	// Part 2 has 1 granule (32 rows) and will be decoded uncached reusing the SAME batch & scratch.
	img1 := buildImage(1, 64)
	img2 := buildImage(2, 32)
	names := []string{"id", "score", "flag", "label", "opt_int"}

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk1 := i5BlockCachePartKey("/tmp/single_granule_safety", "ns", 1, 0)
	pk2 := i5BlockCachePartKey("/tmp/single_granule_safety", "ns", 2, 0)

	parsed1, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img1, false)
	if err != nil {
		t.Fatalf("parse1: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed1, adapterOpts, cache, pk1, true); err != nil {
		t.Fatalf("dicts1: %v", err)
	}

	var scratch typedColumnProjectedBatchScratch
	scratch.skipStringDict = true
	scratch.skipDictBytes = true
	scratch.populateDictHashes = true
	scanDst := make(map[string][]int64, len(names))
	var scanColNames []string
	batch := ProjectedColumnBatch{
		Rows:     parsed1.rowCount,
		Granules: parsed1.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	keepOnlySecond := []bool{false, true}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
		parsed1.part, names, fields, nil, scanDst, &scanColNames, keepOnlySecond, &batch, cache, pk1, true, &scratch,
	); err != nil || !pruned {
		t.Fatalf("decode1 cached single-granule: pruned=%v err=%v", pruned, err)
	}
	if !scratch.batchHasBorrowedSlices {
		t.Fatalf("expected scratch.batchHasBorrowedSlices=true after cached single-granule borrow")
	}

	// Verify zero-copy pointer identity against the cached granule entries for all 5 column types + Valid/Missing.
	wantIDs := append([]int64(nil), batch.Columns[0].Int64s...)
	wantScores := append([]float64(nil), batch.Columns[1].Float64s...)
	wantFlags := append([]bool(nil), batch.Columns[2].Bools...)
	wantCodes := append([]int64(nil), batch.Columns[3].DictCodes...)
	wantArena := append([]byte(nil), batch.Columns[3].DictArena...)
	wantHashes := append([]uint64(nil), batch.Columns[3].DictHashes...)
	wantOptInts := append([]int64(nil), batch.Columns[4].Int64s...)
	wantOptValid := append([]bool(nil), batch.Columns[4].Valid...)
	wantOptMissing := append([]bool(nil), batch.Columns[4].Missing...)

	for ci, colName := range names {
		colPtr := parsed1.part.columnPtrByName(colName)
		g, ok := cache.getGranule(pk1, colPtr.Definition.Name, 1)
		if !ok || g == nil {
			t.Fatalf("expected cached granule 1 for %s", colName)
		}
		switch fields[ci].ValueType {
		case ColumnStoreValueInt64:
			if g.int64s != nil {
				if &batch.Columns[ci].Int64s[0] != &g.int64s[0] {
					t.Fatalf("col %s did not borrow cached single-granule int64s zero-copy", colName)
				}
			} else {
				for j, v := range batch.Columns[ci].Int64s {
					if v != g.int64At(j) {
						t.Fatalf("col %s compact single-granule row %d = %d, want %d", colName, j, v, g.int64At(j))
					}
				}
			}
		case ColumnStoreValueDouble:
			if &batch.Columns[ci].Float64s[0] != &g.float64s[0] {
				t.Fatalf("col %s did not borrow cached single-granule float64s zero-copy", colName)
			}
		case ColumnStoreValueBool:
			if &batch.Columns[ci].Bools[0] != &g.bools[0] {
				t.Fatalf("col %s did not borrow cached single-granule bools zero-copy", colName)
			}
		case ColumnStoreValueString:
			if g.int64s != nil {
				if &batch.Columns[ci].DictCodes[0] != &g.int64s[0] {
					t.Fatalf("col %s did not borrow cached single-granule dictCodes zero-copy", colName)
				}
			} else {
				for j, v := range batch.Columns[ci].DictCodes {
					if v != g.int64At(j) {
						t.Fatalf("col %s compact single-granule dictCode row %d = %d, want %d", colName, j, v, g.int64At(j))
					}
				}
			}
		}
		if len(g.valid) > 0 && &batch.Columns[ci].Valid[0] != &g.valid[0] {
			t.Fatalf("col %s did not borrow cached single-granule valid zero-copy", colName)
		}
		if len(g.missing) > 0 && &batch.Columns[ci].Missing[0] != &g.missing[0] {
			t.Fatalf("col %s did not borrow cached single-granule missing zero-copy", colName)
		}
	}

	// Now simulate the same worker decoding Part 2 via the uncached fallback (cacheable=false)
	// reusing the EXACT same batch and scratch. This MUST NOT mutate Part 1's immutable cache entries!
	parsed2, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img2, false)
	if err != nil {
		t.Fatalf("parse2: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, adapterOpts, nil, pk2, false); err != nil {
		t.Fatalf("dicts2: %v", err)
	}
	batch.Rows = parsed2.rowCount
	batch.Granules = parsed2.granuleCount
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
		parsed2.part, names, fields, nil, scanDst, &scanColNames, nil, &batch, cache, pk2, false, &scratch,
	); err != nil {
		t.Fatalf("decode2 uncached fallback: %v", err)
	}
	if scratch.batchHasBorrowedSlices {
		t.Fatalf("expected scratch.batchHasBorrowedSlices=false after uncached fallback")
	}

	// Re-decode Part 1 from cache and verify every cached value, dict arena byte, and dict hash is 100% intact.
	batchVerify := ProjectedColumnBatch{
		Rows:     parsed1.rowCount,
		Granules: parsed1.granuleCount,
		Columns:  make([]ProjectedColumnSlice, len(names)),
	}
	var scratchVerify typedColumnProjectedBatchScratch
	scratchVerify.skipStringDict = true
	scratchVerify.skipDictBytes = true
	scratchVerify.populateDictHashes = true
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
		parsed1.part, names, fields, nil, scanDst, &scanColNames, keepOnlySecond, &batchVerify, cache, pk1, true, &scratchVerify,
	); err != nil {
		t.Fatalf("verify re-decode1: %v", err)
	}
	for r := range wantIDs {
		if batchVerify.Columns[0].Int64s[r] != wantIDs[r] {
			t.Fatalf("cached id[%d] corrupted: got %d want %d", r, batchVerify.Columns[0].Int64s[r], wantIDs[r])
		}
		if batchVerify.Columns[1].Float64s[r] != wantScores[r] {
			t.Fatalf("cached score[%d] corrupted: got %v want %v", r, batchVerify.Columns[1].Float64s[r], wantScores[r])
		}
		if batchVerify.Columns[2].Bools[r] != wantFlags[r] {
			t.Fatalf("cached flag[%d] corrupted: got %v want %v", r, batchVerify.Columns[2].Bools[r], wantFlags[r])
		}
		if batchVerify.Columns[3].DictCodes[r] != wantCodes[r] {
			t.Fatalf("cached dictCodes[%d] corrupted: got %d want %d", r, batchVerify.Columns[3].DictCodes[r], wantCodes[r])
		}
		if batchVerify.Columns[4].Int64s[r] != wantOptInts[r] ||
			batchVerify.Columns[4].Valid[r] != wantOptValid[r] ||
			batchVerify.Columns[4].Missing[r] != wantOptMissing[r] {
			t.Fatalf("cached opt_int[%d] corrupted", r)
		}
	}
	if string(batchVerify.Columns[3].DictArena) != string(wantArena) {
		t.Fatalf("cached DictArena corrupted after uncached fallback")
	}
	for i, h := range wantHashes {
		if batchVerify.Columns[3].DictHashes[i] != h {
			t.Fatalf("cached DictHashes[%d] corrupted: got 0x%x want 0x%x", i, batchVerify.Columns[3].DictHashes[i], h)
		}
	}

	// Concurrent race check: 8 goroutines simultaneously borrowing Part 1's cached single-granule slices.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p, perr := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img1, false)
			if perr != nil {
				t.Errorf("concurrent parse: %v", perr)
				return
			}
			if derr := typedColumnAdapterDecodeProjectedPartDictionariesCached(&p, adapterOpts, cache, pk1, true); derr != nil {
				t.Errorf("concurrent dicts: %v", derr)
				return
			}
			var sc typedColumnProjectedBatchScratch
			sc.skipStringDict = true
			sc.skipDictBytes = true
			sc.populateDictHashes = true
			sd := make(map[string][]int64, len(names))
			var scn []string
			b := ProjectedColumnBatch{
				Rows:     p.rowCount,
				Granules: p.granuleCount,
				Columns:  make([]ProjectedColumnSlice, len(names)),
			}
			for iter := 0; iter < 16; iter++ {
				b.Rows = p.rowCount
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
					p.part, names, fields, nil, sd, &scn, keepOnlySecond, &b, cache, pk1, true, &sc,
				); err != nil {
					t.Errorf("concurrent decode: %v", err)
					return
				}
				var sum int64
				for r := 0; r < b.Rows; r++ {
					sum += b.Columns[0].Int64s[r] + int64(b.Columns[3].DictHashes[b.Columns[3].DictCodes[r]])
				}
				if sum == 0 && b.Rows > 0 {
					_ = sum
				}
			}
		}()
	}
	wg.Wait()
}

func BenchmarkScanProjectedColumnsParallel_PopulateDictHashes_AB(b *testing.B) {
	// 16 parts x 16384 rows (262,144 rows total), 4096 distinct strings per part.
	col, cleanup := openDictHashesTestCollection(b, "dict_hashes_bench", 16, 16384, 4096)
	defer cleanup()

	cache := newColumnBlockCache(128 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer func() {
		restore()
		cache.Close()
	}()

	cols := []string{"counter_id", "url"}
	// Warm the column block cache (granules, dictionaries, and cached dict hashes).
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       4,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            true,
		ZeroCopyGranules:              true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err != nil {
		b.Fatalf("warmup scan: %v", err)
	}

	var sink uint64
	runDictEntries := func(b *testing.B, populateHashes bool) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var iterXOR atomic.Uint64
			_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
				Workers:                       4,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PopulateDictHashes:            populateHashes,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				urlCol := batch.Columns[1]
				var local uint64
				if populateHashes {
					for _, h := range urlCol.DictHashes {
						local ^= h
					}
				} else {
					arena := urlCol.DictArena
					offs := urlCol.DictOffsets
					n := len(offs) - 1
					start := offs[0]
					for code := 0; code < n; code++ {
						end := offs[code+1]
						if start < end {
							local ^= xxh3.Hash(arena[start:end])
						} else {
							local ^= columnBlockEmptyDictStringXXH3
						}
						start = end
					}
				}
				iterXOR.Add(local)
				return nil
			})
			if err != nil {
				b.Fatalf("scan: %v", err)
			}
			sink ^= iterXOR.Load()
		}
	}
	runPerRowZCG := func(b *testing.B, populateHashes bool) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var iterXOR atomic.Uint64
			_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, ColumnarBatchScanOptions{
				Workers:                       4,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PopulateDictHashes:            populateHashes,
				ZeroCopyGranules:              true,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				urlCol := batch.Columns[1]
				codes := urlCol.DictCodes
				var local uint64
				if populateHashes {
					hashes := urlCol.DictHashes
					for _, code := range codes {
						local ^= hashes[code]
					}
				} else {
					arena := urlCol.DictArena
					offs := urlCol.DictOffsets
					for _, code := range codes {
						start, end := offs[code], offs[code+1]
						if start < end {
							local ^= xxh3.Hash(arena[start:end])
						} else {
							local ^= columnBlockEmptyDictStringXXH3
						}
					}
				}
				iterXOR.Add(local)
				return nil
			})
			if err != nil {
				b.Fatalf("scan: %v", err)
			}
			sink ^= iterXOR.Load()
		}
	}

	b.Run("PartScan_DictEntries/Baseline_RecomputeXXH3", func(b *testing.B) { runDictEntries(b, false) })
	b.Run("PartScan_DictEntries/Cached_PopulateDictHashes", func(b *testing.B) { runDictEntries(b, true) })
	b.Run("ZeroCopyGranules_PerRow/Baseline_RecomputeXXH3", func(b *testing.B) { runPerRowZCG(b, false) })
	b.Run("ZeroCopyGranules_PerRow/Cached_PopulateDictHashes", func(b *testing.B) { runPerRowZCG(b, true) })
	_ = sink
}
