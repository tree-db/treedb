package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/typedcolumn"
)

func TestCompressPolicyPresetDefaultsAndNumericVectorAuto(t *testing.T) {
	t.Run("column_preset_defaults_to_tiered_auto", func(t *testing.T) {
		opts, err := NewColumnCollectionOptions(EnginePresetConfig{
			Columns: []ColumnStoreColumn{
				{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian},
				{Name: "code", Path: "code", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
				{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 4},
			},
		})
		if err != nil {
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		norm, err := normalizeColumnStoreConfig("cp9b_preset", opts.ColumnStore)
		if err != nil {
			t.Fatalf("normalizeColumnStoreConfig: %v", err)
		}
		if norm.CompressionPolicy != TypedColumnTieredAutoCodec {
			t.Fatalf("CompressionPolicy=%q want %q", norm.CompressionPolicy, TypedColumnTieredAutoCodec)
		}
		if norm.TypedColumnCompression != ColumnStoreTypedColumnCompressionAuto {
			t.Fatalf("TypedColumnCompression=%q want %q", norm.TypedColumnCompression, ColumnStoreTypedColumnCompressionAuto)
		}
		if norm.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionAuto {
			t.Fatalf("TypedColumnSectionCompression=%q want %q", norm.TypedColumnSectionCompression, ColumnStoreTypedColumnCompressionAuto)
		}
	})

	t.Run("numeric_and_non_graph_vector_enable_autocodec", func(t *testing.T) {
		fields := []TypedStorageField{
			{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian},
			{Name: "code", Path: "code", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
			{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 4},
			{Name: "fixed_i64", Path: "fixed_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian},
		}
		opts := typedColumnAdapterOptions{
			AutoCodec:                       true,
			DefaultCompressionOnlySupported: true,
		}
		for _, field := range fields {
			col, err := typedColumnAdapterMapFieldWithOptions(field, opts)
			if err != nil {
				t.Fatalf("typedColumnAdapterMapFieldWithOptions(%s): %v", field.Name, err)
			}
			if col.Definition.CompressionSet {
				t.Fatalf("field %s (%s) kept CompressionSet=true (Compression=%s); expected AutoCodec (CompressionSet=false)", field.Name, field.ValueType, col.Definition.Compression)
			}
		}
	})

	t.Run("column_graph_vector_stays_uncompressed_direct_view", func(t *testing.T) {
		vecField := TypedStorageField{
			Name:       "emb",
			Path:       "emb",
			ValueType:  ColumnStoreValueFloat32Vector,
			Owner:      TypedStorageOwnerColumnPart,
			VectorDims: 4,
		}
		opts := typedColumnAdapterOptions{
			AutoCodec:                       true,
			DefaultCompressionOnlySupported: true,
			VectorIndexFields:               map[string]struct{}{"emb": {}},
		}
		col, err := typedColumnAdapterMapFieldWithOptions(vecField, opts)
		if err != nil {
			t.Fatalf("typedColumnAdapterMapFieldWithOptions(graph emb): %v", err)
		}
		if col.Definition.Encoding != typedcolumn.EncodingRawFloat32Vector {
			t.Fatalf("graph vector encoding=%s want %s", col.Definition.Encoding, typedcolumn.EncodingRawFloat32Vector)
		}
		if !col.Definition.CompressionSet || col.Definition.Compression != typedcolumn.CompressionNone {
			t.Fatalf("graph vector compression=(%s, set=%v) want (none, set=true)", col.Definition.Compression, col.Definition.CompressionSet)
		}
	})
}

func TestCompressPolicyCSRSV1HonorsOff(t *testing.T) {
	raw := append(append([]byte(nil), columnRetainedSemanticStreamV1BlockMagic...), bytes.Repeat([]byte(`{"msg":"compressible-csrs-v1-retained-payload-block-data-0123456789"}`), 32)...)
	cfgOff := ColumnStoreConfig{
		BalanceProfile:  CompressionBalanceOff,
		CompressionGoal: CompressionGoalOff,
	}
	encoded, err := encodeColumnRetainedSemanticStreamV1StoredBlockForConfig(cfgOff, raw, maxColumnRetainedSemanticStreamV1CompressedRawBlockBytes)
	if err != nil {
		t.Fatalf("encodeColumnRetainedSemanticStreamV1StoredBlockForConfig(off): %v", err)
	}
	if bytes.HasPrefix(encoded, columnRetainedSemanticStreamV1BlockZSTDMagic) {
		t.Fatalf("CSRS v1 emitted ZSTD block when BalanceOff/CompressionGoalOff is set")
	}
	if bytes.HasPrefix(encoded, columnRetainedSemanticStreamV1BlockMinLZMagic) {
		t.Fatalf("CSRS v1 emitted MinLZ block when BalanceOff/CompressionGoalOff is set")
	}
	if !bytes.HasPrefix(encoded, columnRetainedSemanticStreamV1BlockMagic) {
		t.Fatalf("CSRS v1 did not preserve raw block magic when BalanceOff/CompressionGoalOff is set")
	}
}

func TestCompressPolicyProfileSwitchOnePassConvergence(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		target CompressionBalanceProfile
	}{
		{name: "best_compression_bounded_slow", target: CompressionBalanceBestCompressionBoundedSlow},
		{name: "read_latency", target: CompressionBalanceReadLatency},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := ac2OpenDB(t, dir, true)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			cfg := ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, "")
			cfg.BalanceProfile = CompressionBalanceBalancedPreferFast
			col := ac2CreateCollection(t, mgr, "cp9b_switch_"+tc.name, cfg)

			ids, docs, _ := ac2MakeMixedDocs(0, 1024, 9301)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}

			st1, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: 8192,
				BalanceProfile:       tc.target,
			})
			if err != nil {
				t.Fatalf("pass 1 ColumnStoreCompact(%s): %v", tc.target, err)
			}
			if !st1.Compacted {
				t.Fatalf("pass 1 expected compaction rewrite when switching to %s", tc.target)
			}

			// Verify TCIM policy stamp matches target profile.
			state, closeState, err := col.loadColumnStoreCompactionState(ctx)
			if err != nil {
				t.Fatalf("loadColumnStoreCompactionState: %v", err)
			}
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(
				col.db.ColumnAssetRootDir(),
				state.cfg.AssetManager.Namespace,
				ColumnAssetReadIntegrityVerify,
			)
			if err != nil {
				closeState()
				t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
			}
			wantCode := compresspolicy.BalanceProfile(tc.target).Code5Bit()
			seenTyped := 0
			for _, rec := range state.records {
				if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
					continue
				}
				part, err := decodeColumnManifestPartRecord(rec.value)
				if err != nil {
					_ = readCache.close()
					closeState()
					t.Fatalf("decodeColumnManifestPartRecord: %v", err)
				}
				if part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.AssetRef.PartID != typedColumnPartAssetPartID {
					continue
				}
				seenTyped++
				img, err := readTypedColumnPartImageManifestForCompaction(&readCache, part.AssetRef)
				if err != nil {
					_ = readCache.close()
					closeState()
					t.Fatalf("readTypedColumnPartImageManifestForCompaction: %v", err)
				}
				if !img.PolicyStamp.Present || img.PolicyStamp.ProfileCode != wantCode {
					_ = readCache.close()
					closeState()
					t.Fatalf("policy stamp=%+v want present with profile_code=%d (%s)", img.PolicyStamp, wantCode, tc.target)
				}
			}
			_ = readCache.close()
			closeState()
			if seenTyped == 0 {
				t.Fatal("expected at least one typed_column_part after pass 1")
			}

			st2, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: 8192,
				BalanceProfile:       tc.target,
			})
			if err != nil {
				t.Fatalf("pass 2 ColumnStoreCompact(%s): %v", tc.target, err)
			}
			if st2.Compacted {
				t.Fatalf("pass 2 expected convergence (0 parts rewritten), got Compacted=true PartsBefore=%d PartsAfter=%d", st2.PartsBefore, st2.PartsAfter)
			}
		})
	}
}

func TestCompressPolicyFSSTDictV2ParsersRoundTrip(t *testing.T) {
	// Build a real DICT v2 section containing an FSST-encoded dictionary column
	// by constructing a typedcolumn part image with AllowFSSTDictionaries=true.
	const numEntries = 128
	dict := make(map[string]int64, numEntries)
	wantMin := ""
	wantMax := ""
	for i := 0; i < numEntries; i++ {
		val := fmt.Sprintf("https://service-%02d.internal.example.com/api/v2/collections/events/partitions/%03d/item", i%7, i)
		dict[val] = int64(i)
		if i == 0 || val < wantMin {
			wantMin = val
		}
		if i == 0 || val > wantMax {
			wantMax = val
		}
	}
	part, err := typedcolumn.BuildColumnPart(1, typedcolumn.Options{
		SchemaVersion:     1,
		SchemaMode:        typedcolumn.ColumnSchemaFixed,
		Columns:           []typedcolumn.ColumnDefinition{{Name: "id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64}},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
	}, typedcolumn.Batch{Rows: 1, Columns: map[string][]int64{"id": {1}}})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries:              map[string]map[string]int64{"url": dict, "tag": dict},
		PerColumnDictionaryBlocks: true,
		AllowFSSTDictionaries:     true,
		SectionCompression:        typedcolumn.CompressionNone,
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	var dictSec typedcolumn.ColumnPartImageSection
	found := false
	for _, s := range img.Sections {
		if s.Kind == typedcolumn.ColumnPartImageSectionDictionaries {
			dictSec = s
			found = true
			break
		}
	}
	if !found {
		t.Fatal("missing dictionary section")
	}
	secBytes := img.Bytes[dictSec.Offset : dictSec.Offset+dictSec.Length]
	if len(secBytes) < 12 || binary.LittleEndian.Uint16(secBytes[4:6]) != 2 {
		t.Fatalf("expected DICT v2 section, len=%d", len(secBytes))
	}

	// 1. Verify nativeTypedIndexedDictionarySectionBounds accepts FSST and charges >= rawLen.
	bound, entries, ok, err := nativeTypedIndexedDictionarySectionBounds(img.Bytes, dictSec)
	if err != nil {
		t.Fatalf("nativeTypedIndexedDictionarySectionBounds: %v", err)
	}
	if !ok || entries != uint64(numEntries*2) || bound < uint64(len(secBytes)) {
		t.Fatalf("bounds=(%d, %d, %v) want ok=true entries=%d bound>=%d", bound, entries, ok, numEntries*2, len(secBytes))
	}

	// 2. Verify extractColumnPartStringDictMinMax computes exact min/max.
	outMinMax := make([]columnMetaStringMinMax, 1)
	if err := extractColumnPartStringDictMinMax(img, img.Bytes, map[string]int{"url": 0}, outMinMax, nil); err != nil {
		t.Fatalf("extractColumnPartStringDictMinMax: %v", err)
	}
	if !outMinMax[0].found || !outMinMax[0].hasValue || outMinMax[0].minStr != wantMin || outMinMax[0].maxStr != wantMax {
		t.Fatalf("minmax=%+v want min=%q max=%q", outMinMax[0], wantMin, wantMax)
	}

	// 3. Verify decodeTypedColumnPreparedIndexedDictionariesSection decodes exact forward/reverse/values.
	dec := typedColumnPreparedDictionaryDecoder{data: secBytes, off: 8}
	count, err := dec.u32()
	if err != nil {
		t.Fatalf("read count: %v", err)
	}
	decoded, err := decodeTypedColumnPreparedIndexedDictionariesSection(secBytes, &dec, count, map[string]typedColumnPreparedDictionaryRequestMode{
		"url": {Forward: true, Reverse: true, ValuesByCode: true},
	})
	if err != nil {
		t.Fatalf("decodeTypedColumnPreparedIndexedDictionariesSection: %v", err)
	}
	if len(decoded.Forward["url"]) != numEntries || len(decoded.Reverse["url"]) != numEntries || len(decoded.ValuesByCode["url"]) != numEntries {
		t.Fatalf("decoded sizes=(fwd=%d rev=%d vals=%d) want %d", len(decoded.Forward["url"]), len(decoded.Reverse["url"]), len(decoded.ValuesByCode["url"]), numEntries)
	}
	for s, code := range dict {
		if got := decoded.Forward["url"][s]; got != code {
			t.Fatalf("forward[%q]=%d want %d", s, got, code)
		}
		if got := decoded.Reverse["url"][code]; got != s {
			t.Fatalf("reverse[%d]=%q want %q", code, got, s)
		}
	}
}
