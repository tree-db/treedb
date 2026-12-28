package collections

import (
	"fmt"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func TestColumnBlockCachedDict_EnsureNoNewline(t *testing.T) {
	var nilDict *columnBlockCachedDict
	if nilDict.ensureNoNewline() {
		t.Fatal("nil dict must return false")
	}

	clean := &columnBlockCachedDict{
		dictArena: []byte("http://example.com/a\x00https://www.example.org/b/c?x=1"),
	}
	if !clean.ensureNoNewline() {
		t.Fatal("clean dict expected ensureNoNewline() == true")
	}
	if got := clean.hasNewline.Load(); got != 1 {
		t.Fatalf("clean dict hasNewline=%d want 1", got)
	}
	// Second call must hit cached state (1).
	if !clean.ensureNoNewline() {
		t.Fatal("clean dict cached ensureNoNewline() == false")
	}

	withNL := &columnBlockCachedDict{
		dictArena: []byte("http://example.com/a\nhttps://example.org/b"),
	}
	if withNL.ensureNoNewline() {
		t.Fatal("newline-bearing dict expected ensureNoNewline() == false")
	}
	if got := withNL.hasNewline.Load(); got != 2 {
		t.Fatalf("newline-bearing dict hasNewline=%d want 2", got)
	}
	// Second call must hit cached state (2).
	if withNL.ensureNoNewline() {
		t.Fatal("newline-bearing dict cached ensureNoNewline() == true")
	}

	// Empty arena contains no newline.
	empty := &columnBlockCachedDict{}
	if !empty.ensureNoNewline() {
		t.Fatal("empty dict expected ensureNoNewline() == true")
	}
	if got := empty.hasNewline.Load(); got != 1 {
		t.Fatalf("empty dict hasNewline=%d want 1", got)
	}

	// Verify ProjectedColumnSlice.DictHasNoNewline() lazily populates and reuses
	// the private cached dictionary state, and falls back to scanning uncached arenas.
	cachedClean := &columnBlockCachedDict{dictArena: []byte("https://example.com/a")}
	sClean := ProjectedColumnSlice{DictArena: cachedClean.dictArena, dictCachedDict: cachedClean}
	if cachedClean.hasNewline.Load() != 0 {
		t.Fatalf("expected unknown initial state, got %d", cachedClean.hasNewline.Load())
	}
	if !sClean.DictHasNoNewline() || cachedClean.hasNewline.Load() != 1 {
		t.Fatalf("first cached clean call failed: state=%d", cachedClean.hasNewline.Load())
	}
	// Mutating a second slice sharing the same cached dictionary must reuse cached state 1.
	sClean2 := ProjectedColumnSlice{DictArena: cachedClean.dictArena, dictCachedDict: cachedClean}
	if !sClean2.DictHasNoNewline() || cachedClean.hasNewline.Load() != 1 {
		t.Fatalf("second cached clean call failed: state=%d", cachedClean.hasNewline.Load())
	}

	cachedNL := &columnBlockCachedDict{dictArena: []byte("https://example.com/a\nb")}
	sNL := ProjectedColumnSlice{DictArena: cachedNL.dictArena, dictCachedDict: cachedNL}
	if sNL.DictHasNoNewline() || cachedNL.hasNewline.Load() != 2 {
		t.Fatalf("first cached newline call failed: state=%d", cachedNL.hasNewline.Load())
	}
	if sNL.DictHasNoNewline() || cachedNL.hasNewline.Load() != 2 {
		t.Fatalf("second cached newline call failed: state=%d", cachedNL.hasNewline.Load())
	}

	// Uncached fallback.
	uncachedClean := ProjectedColumnSlice{DictArena: []byte("https://example.com/x")}
	if !uncachedClean.DictHasNoNewline() {
		t.Fatal("uncached clean slice expected true")
	}
	uncachedNL := ProjectedColumnSlice{DictArena: []byte("https://example.com/x\ny")}
	if uncachedNL.DictHasNoNewline() {
		t.Fatal("uncached newline slice expected false")
	}
}

func TestColumnBlockCache_DictHasNoNewlineReuseAcrossScans(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "clean_url", Path: "clean_url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "nl_url", Path: "nl_url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 32,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"clean_url": {ValuesByCode: true},
			"nl_url":    {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 64)
	for i := range rows {
		nlVal := fmt.Sprintf("https://example.org/ok/%d", i%8)
		if i%9 == 0 {
			nlVal = fmt.Sprintf("https://example.org/bad\nline/%d", i%8)
		}
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":        {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"clean_url": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://cdn.test/item/%d", i%8)},
				"nl_url":    {Type: ColumnStoreValueString, Present: true, String: nlVal},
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

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/newline_reuse_test", "ns", 9, 0)
	names := []string{"id", "clean_url", "nl_url"}

	decode := func() ProjectedColumnBatch {
		parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
			t.Fatalf("decode dicts: %v", err)
		}
		var scratch typedColumnProjectedBatchScratch
		scratch.skipStringDict = true
		scratch.skipDictBytes = true
		scanDst := make(map[string][]int64, len(names))
		var scanColNames []string
		batch := ProjectedColumnBatch{
			Rows:     parsed.rowCount,
			Granules: parsed.granuleCount,
			Columns:  make([]ProjectedColumnSlice, len(names)),
		}
		if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
			t.Fatalf("decode batch: %v", err)
		}
		return batch
	}

	b1 := decode()
	c1 := b1.Columns[1].dictCachedDict
	n1 := b1.Columns[2].dictCachedDict
	if c1 == nil || n1 == nil {
		t.Fatalf("scan 1 missing cached dict pointers: clean=%v nl=%v", c1, n1)
	}
	if c1.hasNewline.Load() != 0 || n1.hasNewline.Load() != 0 {
		t.Fatalf("scan 1 should defer newline classification: clean=%d nl=%d", c1.hasNewline.Load(), n1.hasNewline.Load())
	}
	if !b1.Columns[1].DictHasNoNewline() || c1.hasNewline.Load() != 1 {
		t.Fatalf("clean DictHasNoNewline failed: state=%d", c1.hasNewline.Load())
	}
	if b1.Columns[2].DictHasNoNewline() || n1.hasNewline.Load() != 2 {
		t.Fatalf("nl DictHasNoNewline failed: state=%d", n1.hasNewline.Load())
	}

	b2 := decode()
	if b2.Columns[1].dictCachedDict != c1 || b2.Columns[2].dictCachedDict != n1 {
		t.Fatalf("scan 2 did not reuse the same cached dictionary entries")
	}
	if b2.Columns[1].dictCachedDict.hasNewline.Load() != 1 || b2.Columns[2].dictCachedDict.hasNewline.Load() != 2 {
		t.Fatalf("scan 2 lost cached newline state: clean=%d nl=%d",
			b2.Columns[1].dictCachedDict.hasNewline.Load(), b2.Columns[2].dictCachedDict.hasNewline.Load())
	}
	if !b2.Columns[1].DictHasNoNewline() || b2.Columns[2].DictHasNoNewline() {
		t.Fatalf("scan 2 DictHasNoNewline returned unexpected values")
	}
}
