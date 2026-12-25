package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/columnsemantics"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/storagemaintenance"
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
			{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian},
			{Name: "code", Path: "code", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
			{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: 4},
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

		// Fixed-width little-endian int64 remains uncompressed on the writer path
		// (matching TestTypedColumnProductionCompressionPolicySkipsUnsupportedFields2297).
		fixedI64 := TypedStorageField{Name: "fixed_i64", Path: "fixed_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian}
		col, err := typedColumnAdapterMapFieldWithOptions(fixedI64, opts)
		if err != nil {
			t.Fatalf("typedColumnAdapterMapFieldWithOptions(fixed_i64): %v", err)
		}
		if !col.Definition.CompressionSet || col.Definition.Compression != typedcolumn.CompressionNone {
			t.Fatalf("fixed_i64 compression=(%s, set=%v) want (none, set=true)", col.Definition.Compression, col.Definition.CompressionSet)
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

func TestCompressPolicyCP8EncodingsValidateAndRoundTripPreparedState(t *testing.T) {
	i64Field := TypedStorageField{Name: "cnt", Path: "cnt", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt64}
	i32Field := TypedStorageField{Name: "i32", Path: "i32", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueInt32}
	u32Field := TypedStorageField{Name: "u32", Path: "u32", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueUint32}
	u64Field := TypedStorageField{Name: "u64", Path: "u64", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueUint64}
	f32Field := TypedStorageField{Name: "f32", Path: "f32", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueFloat32, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian}
	f64Field := TypedStorageField{Name: "f64", Path: "f64", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueDouble, FixedWidthEncoding: ColumnFixedWidthEncodingLittleEndian}
	vecField := TypedStorageField{Name: "emb", Path: "emb", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4}

	cases := []struct {
		name  string
		field TypedStorageField
		def   typedcolumn.ColumnDefinition
		vals  any
		req   typedColumnPreparedColumnRequest
	}{
		{
			name:  "int64_pco",
			field: i64Field,
			def:   typedcolumn.ColumnDefinition{Name: "cnt", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingPCO, Compression: typedcolumn.CompressionNone},
			vals: func() []int64 {
				out := make([]int64, 64)
				for i := range out {
					out[i] = int64(i * 17)
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: i64Field, Role: typedcolumn.ColumnRolePredicate, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "int64_delta_bitpack",
			field: i64Field,
			def:   typedcolumn.ColumnDefinition{Name: "cnt", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingDeltaBitpack, Compression: typedcolumn.CompressionNone},
			vals: func() []int64 {
				out := make([]int64, 64)
				for i := range out {
					out[i] = int64(1000 + i)
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: i64Field, Role: typedcolumn.ColumnRolePredicate, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "int32_pco",
			field: i32Field,
			def:   typedcolumn.ColumnDefinition{Name: "i32", Type: typedcolumn.ColumnTypeInt32, Encoding: typedcolumn.EncodingPCO, Compression: typedcolumn.CompressionNone},
			vals: func() []int32 {
				out := make([]int32, 64)
				for i := range out {
					out[i] = int32(i * 5)
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: i32Field, Role: typedcolumn.ColumnRoleProjection, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "uint32_pco",
			field: u32Field,
			def:   typedcolumn.ColumnDefinition{Name: "u32", Type: typedcolumn.ColumnTypeUint32, Encoding: typedcolumn.EncodingPCO, Compression: typedcolumn.CompressionNone},
			vals: func() []uint32 {
				out := make([]uint32, 64)
				for i := range out {
					out[i] = uint32(i * 9)
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: u32Field, Role: typedcolumn.ColumnRoleProjection, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "uint64_pco",
			field: u64Field,
			def:   typedcolumn.ColumnDefinition{Name: "u64", Type: typedcolumn.ColumnTypeUint64, Encoding: typedcolumn.EncodingPCO, Compression: typedcolumn.CompressionNone},
			vals: func() []uint64 {
				out := make([]uint64, 64)
				for i := range out {
					out[i] = uint64(i * 13)
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: u64Field, Role: typedcolumn.ColumnRoleProjection, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "float32_pco",
			field: f32Field,
			def:   typedcolumn.ColumnDefinition{Name: "f32", Type: typedcolumn.ColumnTypeFloat32, Encoding: typedcolumn.EncodingPCO, Compression: typedcolumn.CompressionNone},
			vals: func() []float32 {
				out := make([]float32, 64)
				for i := range out {
					out[i] = float32(i) * 0.5
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: f32Field, Role: typedcolumn.ColumnRoleProjection, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "float64_pco",
			field: f64Field,
			def:   typedcolumn.ColumnDefinition{Name: "f64", Type: typedcolumn.ColumnTypeFloat64, Encoding: typedcolumn.EncodingPCO, Compression: typedcolumn.CompressionNone},
			vals: func() []float64 {
				out := make([]float64, 64)
				for i := range out {
					out[i] = float64(i) * 0.25
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: f64Field, Role: typedcolumn.ColumnRoleProjection, Operation: columnsemantics.OpAllRows},
		},
		{
			name:  "float32_vector_bytesplit_minlz",
			field: vecField,
			def:   typedcolumn.ColumnDefinition{Name: "emb", Type: typedcolumn.ColumnTypeFloat32Vector, Encoding: typedcolumn.EncodingByteSplitFloat32Vector, Compression: typedcolumn.CompressionMinLZ, FixedWidthElements: 4},
			vals: func() []float32 {
				out := make([]float32, 64*4)
				for i := range out {
					out[i] = 1.0 + float32(i%4)*0.125
				}
				return out
			}(),
			req: typedColumnPreparedColumnRequest{Field: vecField, Role: typedcolumn.ColumnRoleProjection, Operation: columnsemantics.OpAllRows},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateTypedColumnProductionDefinition(tc.field, tc.def); err != nil {
				t.Fatalf("validateTypedColumnProductionDefinition: %v", err)
			}
			const n = 64
			ids := make([]int64, n)
			for i := range ids {
				ids[i] = int64(i + 1)
			}
			batch := typedcolumn.Batch{
				Rows:    n,
				Columns: map[string][]int64{typedColumnAdapterPrimaryIDColumn: ids},
			}
			switch v := tc.vals.(type) {
			case []int64:
				batch.Columns[tc.def.Name] = v
			case []int32:
				batch.Int32Columns = map[string][]int32{tc.def.Name: v}
			case []uint32:
				batch.Uint32Columns = map[string][]uint32{tc.def.Name: v}
			case []uint64:
				batch.Uint64Columns = map[string][]uint64{tc.def.Name: v}
			case []float32:
				if tc.def.Type == typedcolumn.ColumnTypeFloat32Vector {
					batch.Float32Vectors = map[string][]float32{tc.def.Name: v}
				} else {
					batch.Float32Columns = map[string][]float32{tc.def.Name: v}
				}
			case []float64:
				batch.Float64Columns = map[string][]float64{tc.def.Name: v}
			}
			part, err := typedcolumn.BuildColumnPart(1, typedcolumn.Options{
				SchemaVersion:     1,
				SchemaMode:        typedcolumn.ColumnSchemaFixed,
				PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: n},
				Columns:           []typedcolumn.ColumnDefinition{{Name: typedColumnAdapterPrimaryIDColumn, Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingDeltaVarint}, tc.def},
				LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{typedColumnAdapterPrimaryIDColumn}},
			}, batch)
			if err != nil {
				t.Fatalf("BuildColumnPart: %v", err)
			}
			if err := validateTypedColumnProductionPartColumnLayout(tc.field, part.Columns[tc.def.Name], tc.def.CompressionSet && tc.def.Compression == typedcolumn.CompressionNone); err != nil {
				t.Fatalf("validateTypedColumnProductionPartColumnLayout: %v", err)
			}
			image, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{SectionCompression: typedcolumn.CompressionNone})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			adapterCols, err := typedColumnAdapterColumnsForFieldsWithOptions([]TypedStorageField{tc.field}, typedColumnAdapterOptions{AutoCodec: true, DefaultCompressionOnlySupported: true})
			if err != nil {
				t.Fatalf("typedColumnAdapterColumnsForFieldsWithOptions: %v", err)
			}
			if err := validateTypedColumnAdapterImageSchema(part, adapterCols, 1); err != nil {
				t.Fatalf("validateTypedColumnAdapterImageSchema: %v", err)
			}
			ref := ColumnAssetRef{Kind: ColumnAssetKindTCS1TypedColumnPart, Namespace: "test", Generation: 1, PartID: image.PartID, FileID: 1, Length: int64(len(image.Bytes))}
			physical := ColumnAssetRef{Kind: ColumnAssetKindTCS1PartImage, Namespace: "test", Generation: 1, PartID: columnPhysicalRowAssetPartID, FileID: 1, Length: int64(len(image.Bytes))}
			readRange := func(offset, length int, _ bool) ([]byte, error) {
				return image.Bytes[offset : offset+length], nil
			}
			prepared, diag, err := typedColumnPreparePartStateFromRanges(ref, physical, image.Rows, image.Rows, []TypedStorageField{tc.field}, 1, []typedColumnPreparedColumnRequest{tc.req}, readRange, nil)
			if err != nil {
				t.Fatalf("typedColumnPreparePartStateFromRanges: %v", err)
			}
			if prepared == nil || prepared.Columns[tc.def.Name] == nil {
				t.Fatalf("prepared state missing column %q (diag=%+v)", tc.def.Name, diag)
			}
		})
	}

	t.Run("standalone_validators_reject_compression", func(t *testing.T) {
		denseVec := TypedStorageField{Name: "u8v", Path: "u8v", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueUint8Vector, ElementsPerRow: 4}
		denseDef := typedcolumn.ColumnDefinition{Name: "u8v", Type: typedcolumn.ColumnTypeUint8Vector, Encoding: typedcolumn.EncodingRawUint8Vector, FixedWidthElements: 4, Compression: typedcolumn.CompressionZSTD}
		if err := validateTypedColumnProductionDenseNumericVectorDefinition(denseVec, denseDef); !errors.Is(err, errTypedColumnProductionLayoutUnsupported) {
			t.Fatalf("dense vector standalone validator err=%v want unsupported", err)
		}
		fixedBytes := TypedStorageField{Name: "fb", Path: "fb", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueByteVector, BytesPerRow: 4}
		fixedDef := typedcolumn.ColumnDefinition{Name: "fb", Type: typedcolumn.ColumnTypeFixedBytes, Encoding: typedcolumn.EncodingRawFixedBytes, FixedWidthElements: 4, Compression: typedcolumn.CompressionLZ4}
		if err := validateTypedColumnProductionFixedBytesDefinition(fixedBytes, fixedDef); !errors.Is(err, errTypedColumnProductionLayoutUnsupported) {
			t.Fatalf("fixed bytes standalone validator err=%v want unsupported", err)
		}
		packed := TypedStorageField{Name: "pb", Path: "pb", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValuePackedBitVector, ElementsPerRow: 8, BitsPerElement: 1}
		packedDef := typedcolumn.ColumnDefinition{Name: "pb", Type: typedcolumn.ColumnTypePackedBitVector, Encoding: typedcolumn.EncodingRawPackedBitVector, FixedWidthElements: 8, BitsPerElement: 1, Compression: typedcolumn.CompressionSnappy}
		if err := validateTypedColumnProductionPackedUintVectorDefinition(packed, packedDef); !errors.Is(err, errTypedColumnProductionLayoutUnsupported) {
			t.Fatalf("packed uint vector standalone validator err=%v want unsupported", err)
		}
	})
}

func TestCompressPolicyColumnGraphDefaultKeepsIndexedVectorRaw(t *testing.T) {
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	const dims = 8
	meta := &CollectionMeta{
		Name: "cp9b_graph_raw_vec",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                       true,
				CompressionPolicy:             TypedColumnTieredAutoCodec,
				TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
				TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionAuto,
				Columns: []ColumnStoreColumn{
					{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: dims},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{Name: "embedding_idx", Field: "embedding", Dimensions: dims, Metric: VectorMetricCosine, Strategy: VectorIndexStrategyColumnGraph},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const nRows = 128
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		vec := make([]float32, dims)
		for j := range vec {
			// Highly compressible repeated structure so AutoCodec would pick ByteSplit if unpinned.
			vec[j] = 1.0 + float32(j)*0.001
		}
		ids[i] = []byte(fmt.Sprintf("d%04d", i))
		raw, err := json.Marshal(map[string]any{"id": i + 1, "embedding": vec})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	state, closeState, err := col.loadColumnStoreCompactionState(context.Background())
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(
		col.db.ColumnAssetRootDir(),
		state.cfg.AssetManager.Namespace,
		ColumnAssetReadIntegrityVerify,
	)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = readCache.close() }()

	checked := 0
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		partRec, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if partRec.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || partRec.AssetRef.PartID != typedColumnPartAssetPartID {
			continue
		}
		raw, err := readCache.read(partRec.AssetRef, nil)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		img, err := typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		projected, err := columnVectorGraphTypedColumnProjectionPart(state.cfg, img)
		if err != nil {
			t.Fatalf("columnVectorGraphTypedColumnProjectionPart: %v", err)
		}
		cert, err := typedcolumn.CertifyColumnPartLayoutContractFromImage(img)
		if err != nil {
			t.Fatalf("CertifyColumnPartLayoutContractFromImage: %v", err)
		}
		certCol, ok := cert.Column("embedding")
		if !ok {
			t.Fatal("missing embedding certification")
		}
		sec, err := columnVectorGraphTypedColumnVectorSection(img, "embedding")
		if err != nil {
			t.Fatalf("columnVectorGraphTypedColumnVectorSection: %v", err)
		}
		if err := validateColumnVectorGraphTypedColumnDenseVectorSection(projected, sec, certCol, "embedding", nRows, dims); err != nil {
			t.Fatalf("validateColumnVectorGraphTypedColumnDenseVectorSection: %v", err)
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("expected at least one typed_column_part for column_graph collection")
	}
}

func TestCompressPolicyTieredCompactBalanceOffTriggersCheckCodec(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	cfg := ac2TieredAutoCodecConfig(TypedColumnTieredAutoCodec, "")
	col := ac2CreateCollection(t, mgr, "cp9b_balance_off_checkcodec", cfg)
	ids, docs, _ := ac2MakeMixedDocs(0, 512, 9302)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Switch metadata to BalanceOff + CompressionGoalAuto + TypedColumnCompression="none"
	// against the existing compressed L0 part (updating the manifest header schema hash
	// and identity checksum to match) and verify countUncompactedL0Generations flags it
	// for codec rewrite via checkCodec.
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	baseRoot := state.baseRoot
	rootName := state.rootName
	snap := state.manifest
	origRecords := make([]columnManifestRecord, len(state.records))
	for i, rec := range state.records {
		origRecords[i] = columnManifestRecord{key: append([]byte(nil), rec.key...), value: append([]byte(nil), rec.value...)}
	}
	closeState()

	meta := col.currentMeta().copy()
	meta.Options.ColumnStore.BalanceProfile = CompressionBalanceOff
	meta.Options.ColumnStore.CompressionGoal = CompressionGoalAuto
	meta.Options.ColumnStore.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
	meta.Options.ColumnStore.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionNone
	normalizedCfg, err := normalizeColumnStoreConfig(meta.Name, meta.Options.ColumnStore)
	if err != nil {
		t.Fatalf("normalizeColumnStoreConfig: %v", err)
	}
	encIn := ColumnPublishManifestEncodeInput{
		Collection:        snap.Collection,
		ColumnStore:       *normalizedCfg,
		Operation:         snap.Operation,
		AppliedCommandLSN: snap.AppliedCommandLSN,
	}
	var newHeader []byte
	updatedRecords := make([]columnManifestRecord, len(origRecords))
	for i, rec := range origRecords {
		if bytes.Equal(rec.key, columnManifestHeaderRecordKeyBytes) {
			newHeader = append([]byte(nil), rec.value...)
			binary.BigEndian.PutUint64(newHeader[len(newHeader)-48:len(newHeader)-40], normalizedCfg.SchemaHash)
			updatedRecords[i] = columnManifestRecord{key: rec.key, value: newHeader}
		} else {
			updatedRecords[i] = rec
		}
	}
	if len(newHeader) == 0 {
		t.Fatal("missing manifest header record")
	}
	activeRecords, err := activeColumnManifestRecordsForScan(updatedRecords, snap.Generation)
	if err != nil {
		t.Fatalf("activeColumnManifestRecordsForScan: %v", err)
	}
	normalizedCfg.ActiveManifest.Checksum = checksumColumnManifestRecords(encIn, snap.Generation, activeRecords)
	if normalizedCfg.RecoveryAuthoritativeManifest != nil {
		rec := *normalizedCfg.ActiveManifest
		normalizedCfg.RecoveryAuthoritativeManifest = &rec
	}
	meta.Options.ColumnStore = normalizedCfg
	encodedMeta, err := encodeCollectionMeta(*meta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta: %v", err)
	}
	deltaEntries := []systemTargetEntry{
		{key: append([]byte(nil), columnManifestHeaderRecordKeyBytes...), value: newHeader},
		{key: []byte(columnManifestIdentityRecordKey), value: encodeColumnManifestIdentityRecord(*normalizedCfg.ActiveManifest)},
	}
	if bytes.Compare(deltaEntries[0].key, deltaEntries[1].key) > 0 {
		deltaEntries[0], deltaEntries[1] = deltaEntries[1], deltaEntries[0]
	}
	if _, _, err := d.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
		storagemaintenance.ColumnAssetRewritePlan(),
		[]backenddb.StorageMaintenanceRootDeltaPublishInput{{
			BaseRoot: baseRoot,
			Iter:     &systemTargetIterator{entries: deltaEntries},
		}},
		nil,
		func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return buildSystemDeltaIterator(map[string][]byte{
				systemCollectionMetaKey(meta.Name): encodedMeta,
				systemCollectionRootKey(rootName):  encodeRootID(rootIDs[0]),
			})
		},
	); err != nil {
		t.Fatalf("PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder: %v", err)
	}
	col.setMetaPtr(meta)

	summary, err := col.countUncompactedL0Generations(ctx, 1, false, ColumnStoreTypedColumnCompressionNone, false, false)
	if err != nil {
		t.Fatalf("countUncompactedL0Generations: %v", err)
	}
	if summary.recompressParts == 0 {
		t.Fatalf("expected BalanceOff + GoalAuto + none to flag compressed L0 part via checkCodec, got summary=%+v", summary)
	}
}

func TestCompressPolicyAggregateMetadataHonorsOff(t *testing.T) {
	entries := make([]columnAggregateMetadataEntry, 128)
	for i := range entries {
		entries[i] = columnAggregateMetadataEntry{
			Group: fmt.Sprintf("group_%02d_repeated_prefix_value", i%8),
			Hour:  i % 24,
			Count: i + 1,
			Min:   1,
			Max:   int64(i + 1),
		}
	}
	asset := columnAggregateMetadataAsset{
		Collection:    "events",
		Namespace:     "ns",
		Generation:    1,
		PartID:        1,
		AggregateName: "agg",
		GroupColumn:   "grp",
		ValueColumn:   "val",
		Rows:          128,
		Entries:       entries,
	}
	headerSize := columnAggregateMetadataHeaderEncodedSize(asset)

	rawOff, err := encodeColumnAggregateMetadataAssetWithPolicy(asset, CompressionBalanceOff, CompressionGoalAuto)
	if err != nil {
		t.Fatalf("encode(BalanceOff): %v", err)
	}
	if got := rawOff[headerSize]; got != tcamV5CodecRaw {
		t.Fatalf("BalanceOff codec=%d want raw(%d)", got, tcamV5CodecRaw)
	}

	rawGoalOff, err := encodeColumnAggregateMetadataAssetWithPolicy(asset, CompressionBalanceAuto, CompressionGoalOff)
	if err != nil {
		t.Fatalf("encode(GoalOff): %v", err)
	}
	if got := rawGoalOff[headerSize]; got != tcamV5CodecRaw {
		t.Fatalf("GoalOff codec=%d want raw(%d)", got, tcamV5CodecRaw)
	}

	rawAuto, err := encodeColumnAggregateMetadataAssetWithPolicy(asset, CompressionBalanceAuto, CompressionGoalAuto)
	if err != nil {
		t.Fatalf("encode(Auto): %v", err)
	}
	if got := rawAuto[headerSize]; got != tcamV5CodecMinLZChunked {
		t.Fatalf("Auto codec=%d want minlz(%d)", got, tcamV5CodecMinLZChunked)
	}
}

func TestFloat32VectorAutoSelectsByteSplitAndKeepsIndexedRaw(t *testing.T) {
	dir := t.TempDir()
	d, mgr := ac2OpenDB(t, dir, true)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	const dims = 32
	meta := &CollectionMeta{
		Name: "prb_1276_f32_vec_auto",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                       true,
				CompressionPolicy:             TypedColumnTieredAutoCodec,
				TypedColumnCompression:        ColumnStoreTypedColumnCompressionAuto,
				TypedColumnSectionCompression: ColumnStoreTypedColumnCompressionAuto,
				Columns: []ColumnStoreColumn{
					{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: dims},
					{Name: "aux_vec", Path: "aux_vec", ValueType: ColumnStoreValueFloat32Vector, Owner: TypedStorageOwnerColumnPart, VectorDims: dims},
				},
			},
		},
		VectorIndexes: []VectorIndexDefinition{
			{Name: "embedding_idx", Field: "embedding", Dimensions: dims, Metric: VectorMetricCosine, Strategy: VectorIndexStrategyColumnGraph},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const nRows = 256
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	wantAux := make([][]float32, nRows)
	for i := 0; i < nRows; i++ {
		vec := make([]float32, dims)
		for j := range vec {
			// Highly compressible shared exponent/mantissa structure.
			vec[j] = 1.0 + float32(j)*0.001
		}
		wantAux[i] = vec
		ids[i] = []byte(fmt.Sprintf("v%04d", i))
		raw, err := json.Marshal(map[string]any{"id": i + 1, "embedding": vec, "aux_vec": vec})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	state, closeState, err := col.loadColumnStoreCompactionState(context.Background())
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	defer closeState()
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(
		col.db.ColumnAssetRootDir(),
		state.cfg.AssetManager.Namespace,
		ColumnAssetReadIntegrityVerify,
	)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = readCache.close() }()

	checked := 0
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		partRec, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if partRec.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || partRec.AssetRef.PartID != typedColumnPartAssetPartID {
			continue
		}
		raw, err := readCache.read(partRec.AssetRef, nil)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		img, err := typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		embSec, err := columnVectorGraphTypedColumnVectorSection(img, "embedding")
		if err != nil {
			t.Fatalf("embedding section: %v", err)
		}
		if embSec.Encoding != typedcolumn.EncodingRawFloat32Vector || embSec.Compression != typedcolumn.CompressionNone {
			t.Fatalf("indexed embedding expected raw/none, got encoding=%s compression=%s", embSec.Encoding, embSec.Compression)
		}
		auxSec, ok := typedColumnAdapterColumnDataSection(img, "aux_vec")
		if !ok {
			t.Fatal("missing aux_vec data section")
		}
		if auxSec.Encoding != typedcolumn.EncodingByteSplitFloat32Vector || auxSec.Compression == typedcolumn.CompressionNone {
			t.Fatalf("non-indexed compressible aux_vec expected byte_split+codec, got encoding=%s compression=%s", auxSec.Encoding, auxSec.Compression)
		}
		part, err := typedcolumn.ColumnPartFromImage(img)
		if err != nil {
			t.Fatalf("ColumnPartFromImage: %v", err)
		}
		gotFlat, err := part.DenseFloat32VectorColumn("aux_vec", nil)
		if err != nil {
			t.Fatalf("DenseFloat32VectorColumn(aux_vec): %v", err)
		}
		if len(gotFlat.Values) != nRows*dims {
			t.Fatalf("decoded aux_vec len=%d want %d", len(gotFlat.Values), nRows*dims)
		}
		for i := 0; i < nRows; i++ {
			for j := 0; j < dims; j++ {
				if math.Float32bits(gotFlat.Values[i*dims+j]) != math.Float32bits(wantAux[i][j]) {
					t.Fatalf("aux_vec[%d][%d] = %g want %g", i, j, gotFlat.Values[i*dims+j], wantAux[i][j])
				}
			}
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("expected at least one typed_column_part")
	}
}

func TestTypedColumnAdapterAllowsFSSTDictionaries(t *testing.T) {
	if typedColumnAdapterAllowsFSSTDictionaries(typedColumnAdapterOptions{
		AutoCodec:        true,
		AutoCodecOptions: typedcolumn.AutoCodecOptions{Tier: compresspolicy.TierGen0ColumnL0, Goal: compresspolicy.GoalBalanced, HasGoal: true},
	}) {
		t.Fatal("expected L0 ingest to skip FSST dictionary training")
	}
	if typedColumnAdapterAllowsFSSTDictionaries(typedColumnAdapterOptions{
		AutoCodec:        true,
		AutoCodecOptions: typedcolumn.AutoCodecOptions{Goal: compresspolicy.GoalWriteSpeed, HasGoal: true},
	}) {
		t.Fatal("expected GoalWriteSpeed to skip FSST dictionary training")
	}
	if typedColumnAdapterAllowsFSSTDictionaries(typedColumnAdapterOptions{
		AutoCodec:        true,
		AutoCodecOptions: typedcolumn.AutoCodecOptions{BalanceProfile: compresspolicy.BalanceFastestPreferSpeed},
	}) {
		t.Fatal("expected BalanceFastestPreferSpeed to skip FSST dictionary training")
	}
	if !typedColumnAdapterAllowsFSSTDictionaries(typedColumnAdapterOptions{
		AutoCodec:        true,
		AutoCodecOptions: typedcolumn.AutoCodecOptions{Tier: compresspolicy.TierGen1ColumnL1, Goal: compresspolicy.GoalBalanced, HasGoal: true},
	}) {
		t.Fatal("expected L1 balanced compaction to allow FSST dictionary training")
	}
	if !typedColumnAdapterAllowsFSSTDictionaries(typedColumnAdapterOptions{
		AutoCodec:        true,
		AutoCodecOptions: typedcolumn.AutoCodecOptions{BalanceProfile: compresspolicy.BalanceBestCompressionBoundedSlow},
	}) {
		t.Fatal("expected BalanceBestCompressionBoundedSlow to allow FSST dictionary training")
	}
}
