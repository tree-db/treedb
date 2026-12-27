package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"treedb.dev/internal/remotecolumn"
	"treedb.dev/internal/typedcolumn"
)

func buildTestPFORPartAndImage(
	t *testing.T,
	partID uint64,
	rowsPerGranule int,
	ids []int64,
	statusDict []string,
	statusCodes []uint32,
	scores []int64,
	scoreEncoding typedcolumn.Encoding,
	dictOrdered bool,
) (*typedcolumn.ColumnPart, typedcolumn.ColumnPartImage, []TypedStorageField, uint32) {
	t.Helper()
	fields := []TypedStorageField{
		{Name: "status", Path: "status", ValueType: ColumnStoreValueString, Dictionary: true, Owner: "typed_column_part"},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueInt64, Owner: "typed_column_part"},
	}
	const schemaVer uint32 = 1

	statusI64 := make([]int64, len(statusCodes))
	for i, c := range statusCodes {
		statusI64[i] = int64(c)
	}
	dictMap := make(map[string]int64, len(statusDict))
	for code, val := range statusDict {
		dictMap[val] = int64(code)
	}

	opts := typedcolumn.Options{
		SchemaVersion: schemaVer,
		SchemaMode:    typedcolumn.ColumnSchemaFixed,
		Columns: []typedcolumn.ColumnDefinition{
			{
				Name:        typedColumnAdapterPrimaryIDColumn,
				Type:        typedcolumn.ColumnTypeInt64,
				Encoding:    typedcolumn.EncodingRawInt64,
				Compression: typedcolumn.CompressionNone,
			},
			{
				Name:        "status",
				Type:        typedcolumn.ColumnTypeLowCardinalityCode,
				Encoding:    typedcolumn.EncodingUint32PFOR,
				Compression: typedcolumn.CompressionNone,
				Cardinality: uint32(len(statusDict)),
			},
			{
				Name:        "score",
				Type:        typedcolumn.ColumnTypeInt64,
				Encoding:    scoreEncoding,
				Compression: typedcolumn.CompressionNone,
			},
		},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{typedColumnAdapterPrimaryIDColumn}},
		SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: typedColumnAdapterPrimaryIDColumn}}},
		PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: rowsPerGranule},
	}
	part, err := typedcolumn.BuildColumnPart(partID, opts, typedcolumn.Batch{
		Rows: len(ids),
		Columns: map[string][]int64{
			typedColumnAdapterPrimaryIDColumn: ids,
			"status":                          statusI64,
			"score":                           scores,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	metaDict := map[string]int64{
		"status\x00" + typedColumnAdapterMetadataValueTypeMark + "\x00" + string(ColumnStoreValueString):                        0,
		"status\x00" + typedColumnAdapterMetadataDictionaryIdentityMark + "\x00" + typedColumnAdapterStringDictionaryIdentity:   1,
		"status\x00" + typedColumnAdapterMetadataDictionaryOrderMark + "\x00" + typedColumnAdapterStringDictionaryOrder:         2,
		"status\x00" + typedColumnAdapterMetadataDictionaryCollationMark + "\x00" + typedColumnAdapterStringDictionaryCollation: 3,
		"score\x00" + typedColumnAdapterMetadataValueTypeMark + "\x00" + string(ColumnStoreValueInt64):                          4,
	}
	image, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			"status":                             dictMap,
			typedColumnAdapterMetadataDictionary: metaDict,
		},
		DictionaryOrder: map[string]bool{
			"status": dictOrdered,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	return part, image, fields, schemaVer
}

func TestPFORCollectionProductionStringValidation(t *testing.T) {
	nonNullField := TypedStorageField{
		Name:       "status",
		Path:       "status",
		ValueType:  ColumnStoreValueString,
		Dictionary: true,
		Nullable:   false,
	}
	nullableField := TypedStorageField{
		Name:       "status_opt",
		Path:       "status_opt",
		ValueType:  ColumnStoreValueString,
		Dictionary: true,
		Nullable:   true,
	}

	if err := validateTypedColumnProductionStringDefinition(nonNullField, typedcolumn.ColumnDefinition{
		Name:     "status",
		Type:     typedcolumn.ColumnTypeLowCardinalityCode,
		Encoding: typedcolumn.EncodingLowCardinalityUint32,
	}); err != nil {
		t.Fatalf("EncodingLowCardinalityUint32 unexpectedly rejected: %v", err)
	}
	if err := validateTypedColumnProductionStringDefinition(nonNullField, typedcolumn.ColumnDefinition{
		Name:     "status",
		Type:     typedcolumn.ColumnTypeLowCardinalityCode,
		Encoding: typedcolumn.EncodingUint32PFOR,
	}); err != nil {
		t.Fatalf("EncodingUint32PFOR unexpectedly rejected: %v", err)
	}
	if err := validateTypedColumnProductionStringDefinition(nonNullField, typedcolumn.ColumnDefinition{
		Name:     "status",
		Type:     typedcolumn.ColumnTypeLowCardinalityCode,
		Encoding: typedcolumn.EncodingRawInt64,
	}); err == nil {
		t.Fatalf("expected EncodingRawInt64 to be rejected for non-nullable string")
	}
	if err := validateTypedColumnProductionStringDefinition(nullableField, typedcolumn.ColumnDefinition{
		Name:     "status_opt",
		Type:     typedcolumn.ColumnTypeLowCardinalityCode,
		Encoding: typedcolumn.EncodingUint32PFOR,
	}); err == nil {
		t.Fatalf("expected EncodingUint32PFOR to be rejected for nullable string")
	}
	if err := validateTypedColumnProductionStringDefinition(nullableField, typedcolumn.ColumnDefinition{
		Name:     "status_opt",
		Type:     typedcolumn.ColumnTypeLowCardinalityCode,
		Encoding: typedcolumn.EncodingNullableInt64,
	}); err != nil {
		t.Fatalf("EncodingNullableInt64 unexpectedly rejected for nullable string: %v", err)
	}
}

func TestPFORCollectionDenseAndProjectedDecode(t *testing.T) {
	// Sorted adapter dictionary with EncodingUint32PFOR: "apple" (0), "mango" (1), "zebra" (2).
	dict := []string{"apple", "mango", "zebra"}
	rawStatuses := []string{"zebra", "apple", "zebra", "mango", "zebra", "apple", "zebra", "mango", "apple", "zebra"}
	codes := []uint32{2, 0, 2, 1, 2, 0, 2, 1, 0, 2}
	ids := make([]int64, len(rawStatuses))
	scores := make([]int64, len(rawStatuses))
	for i := range rawStatuses {
		ids[i] = int64(100 + i)
		scores[i] = int64((i + 1) * 10)
	}

	_, image, fields, schemaVer := buildTestPFORPartAndImage(
		t, 7001, 4, ids, dict, codes, scores, typedcolumn.EncodingRawInt64, false,
	)
	adapterPart, err := typedColumnAdapterPartFromImage(typedColumnAdapterOptions{
		SchemaVersion: schemaVer,
		Fields:        fields,
	}, image)
	if err != nil {
		t.Fatalf("typedColumnAdapterPartFromImage: %v", err)
	}

	// 1. typedColumnDenseStringCodeColumn accepts EncodingUint32PFOR.
	adapterCol, partCol, card, err := typedColumnDenseStringCodeColumn(adapterPart, fields, "status", "group")
	if err != nil {
		t.Fatalf("typedColumnDenseStringCodeColumn: %v", err)
	}
	if partCol.Definition.Encoding != typedcolumn.EncodingUint32PFOR {
		t.Fatalf("encoding=%s want %s", partCol.Definition.Encoding, typedcolumn.EncodingUint32PFOR)
	}
	if card != 3 {
		t.Fatalf("cardinality=%d want 3", card)
	}
	valsByCode, err := typedColumnDenseStringValuesByCode(adapterCol, card, "group")
	if err != nil {
		t.Fatalf("typedColumnDenseStringValuesByCode: %v", err)
	}
	if valsByCode[0] != "apple" || valsByCode[1] != "mango" || valsByCode[2] != "zebra" {
		t.Fatalf("valsByCode=%v want [apple mango zebra]", valsByCode)
	}
	if adapterCol.dictValuesOrder != typedColumnAdapterDictOrderSorted {
		t.Fatalf("dictValuesOrder=%d want %d (cached sorted)", adapterCol.dictValuesOrder, typedColumnAdapterDictOrderSorted)
	}

	// 2. typedColumnAdapterCanCacheColumnGranules accepts EncodingUint32PFOR.
	if !typedColumnAdapterCanCacheColumnGranules(fields[0], &adapterCol, partCol) {
		t.Fatalf("expected typedColumnAdapterCanCacheColumnGranules=true for EncodingUint32PFOR")
	}

	// 3. Projected batch decode decodes PFOR dictionary codes cleanly.
	batch := ProjectedColumnBatch{Rows: len(rawStatuses), Columns: make([]ProjectedColumnSlice, len(fields))}
	scanDst := make(map[string][]int64)
	var scanColNames []string
	if err := typedColumnAdapterDecodeProjectedBatch(
		adapterPart,
		[]string{"status", "score"},
		fields,
		scanDst,
		&scanColNames,
		&batch,
	); err != nil {
		t.Fatalf("typedColumnAdapterDecodeProjectedBatch: %v", err)
	}
	if batch.Rows != len(rawStatuses) {
		t.Fatalf("batch.Rows=%d want %d", batch.Rows, len(rawStatuses))
	}
	statusCol := batch.Columns[0]
	if !statusCol.DictSorted {
		t.Fatalf("expected DictSorted=true for sorted PFOR adapter dictionary")
	}
	if len(statusCol.DictCodes) != len(rawStatuses) {
		t.Fatalf("len(DictCodes)=%d want %d", len(statusCol.DictCodes), len(rawStatuses))
	}
	for i, want := range rawStatuses {
		got := statusCol.Dict[statusCol.DictCodes[i]]
		if got != want {
			t.Fatalf("row %d: got %q want %q", i, got, want)
		}
	}

	// 4. String equality predicate scan works on EncodingUint32PFOR.
	appleCode, ok := adapterPart.Dictionary["status"]["apple"]
	if !ok {
		t.Fatalf("missing apple in dictionary")
	}
	var matchedIDs []int64
	_, _, matched, err := scanTypedColumnStringEqualityPredicateCodes(
		adapterPart.Part,
		"status",
		uint32(appleCode),
		true,
		func(_ int, primaryID int64) error {
			matchedIDs = append(matchedIDs, primaryID)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("scanTypedColumnStringEqualityPredicateCodes: %v", err)
	}
	if matched != 3 || len(matchedIDs) != 3 || matchedIDs[0] != 101 || matchedIDs[1] != 105 || matchedIDs[2] != 108 {
		t.Fatalf("matched=%d ids=%v want 3 [101 105 108]", matched, matchedIDs)
	}
}

func TestPFORCollectionRowFetchBlockCache(t *testing.T) {
	dict := []string{"apple", "mango", "zebra"}
	rawStatuses := []string{"zebra", "apple", "zebra", "mango", "zebra", "apple", "zebra", "mango"}
	codes := []uint32{2, 0, 2, 1, 2, 0, 2, 1}
	ids := []int64{0, 1, 2, 3, 4, 5, 6, 7}
	scores := []int64{10, 20, 30, 40, 50, 60, 70, 80}

	_, image, fields, schemaVer := buildTestPFORPartAndImage(
		t, 7002, 4, ids, dict, codes, scores, typedcolumn.EncodingRawInt64, false,
	)
	adapterPart, err := typedColumnAdapterPartFromImage(typedColumnAdapterOptions{
		SchemaVersion: schemaVer,
		Fields:        fields,
	}, image)
	if err != nil {
		t.Fatalf("typedColumnAdapterPartFromImage: %v", err)
	}

	if !isBlockCacheableRowFetchColumn(adapterPart, "status", fields[0]) {
		t.Fatalf("expected isBlockCacheableRowFetchColumn=true for EncodingUint32PFOR")
	}

	blockCache := newColumnBlockCache(1 << 20)
	partKey := columnBlockPartKey{
		rootDir:          "test",
		namespace:        "pfor",
		fileID:           1,
		offset:           0,
		length:           int64(len(image.Bytes)),
		verifiedChecksum: 1,
	}
	sortedRows := []int{0, 1, 3, 5, 7}
	var scratch typedColumnProjectedBatchScratch
	chargeMem := func(int64) error { return nil }

	// Cache miss decode (exercises typedColumnAdapterDecodeGranuleMiss).
	colMiss, _, usedMiss, err := decodeSelectedColumnFromBlockCache(
		adapterPart, blockCache, partKey, "status", fields[0], sortedRows, &scratch, chargeMem,
	)
	if err != nil {
		t.Fatalf("decodeSelectedColumnFromBlockCache (miss): %v", err)
	}
	if !usedMiss {
		t.Fatalf("expected block cache decode used=true on miss")
	}
	for i, rowIdx := range sortedRows {
		if colMiss.Strings[i] != rawStatuses[rowIdx] {
			t.Fatalf("miss row %d: got %q want %q", rowIdx, colMiss.Strings[i], rawStatuses[rowIdx])
		}
	}

	// Cache hit decode.
	colHit, _, usedHit, err := decodeSelectedColumnFromBlockCache(
		adapterPart, blockCache, partKey, "status", fields[0], sortedRows, &scratch, chargeMem,
	)
	if err != nil {
		t.Fatalf("decodeSelectedColumnFromBlockCache (hit): %v", err)
	}
	if !usedHit {
		t.Fatalf("expected block cache decode used=true on hit")
	}
	for i, rowIdx := range sortedRows {
		if colHit.Strings[i] != rawStatuses[rowIdx] {
			t.Fatalf("hit row %d: got %q want %q", rowIdx, colHit.Strings[i], rawStatuses[rowIdx])
		}
	}

	// Non-cache selected row fetch path.
	scanDst := make(map[string][]int64)
	var scanColNames []string
	cols, _, err := decodeTypedColumnSelectedRows(
		adapterPart,
		[]string{"status", "score"},
		fields,
		sortedRows,
		scanDst,
		&scanColNames,
		chargeMem,
	)
	if err != nil {
		t.Fatalf("decodeTypedColumnSelectedRows: %v", err)
	}
	for i, rowIdx := range sortedRows {
		if cols[0].Strings[i] != rawStatuses[rowIdx] {
			t.Fatalf("direct row %d: got %q want %q", rowIdx, cols[0].Strings[i], rawStatuses[rowIdx])
		}
		if cols[1].Int64s[i] != scores[rowIdx] {
			t.Fatalf("direct score row %d: got %d want %d", rowIdx, cols[1].Int64s[i], scores[rowIdx])
		}
	}
}

func TestPFORCollectionRemoteHNSWFilterScan(t *testing.T) {
	rawStatuses := []string{"zebra", "apple", "zebra", "mango", "apple", "zebra"}
	dict, codes, err := typedcolumn.AssignFrequencyOrderedCodes(rawStatuses)
	if err != nil {
		t.Fatalf("AssignFrequencyOrderedCodes: %v", err)
	}
	ids := []int64{0, 1, 2, 3, 4, 5}
	scores := []int64{1, 2, 3, 4, 5, 6}

	_, image, _, _ := buildTestPFORPartAndImage(
		t, 7003, 3, ids, dict, codes, scores, typedcolumn.EncodingRawInt64, false,
	)

	tcaPath := filepath.Join(t.TempDir(), "remote-pfor.tca")
	unreg := remotecolumn.Register(tcaPath, int64(len(image.Bytes)), bytes.NewReader(image.Bytes), nil)
	defer unreg()

	partInfo := remoteTypedColumnPartInfo{
		tcaPath: tcaPath,
		part: columnManifestPartSnapshot{
			AssetRef: ColumnAssetRef{
				Offset: 0,
				Length: int64(len(image.Bytes)),
			},
		},
	}

	// Match "apple" (rows 1 and 4).
	matches, partRows, handled, err := scanRemoteTypedColumnPartMatches(
		context.Background(),
		remoteHNSWDeclaredFilterSpec{
			colName: "status",
			strVal:  "apple",
		},
		partInfo,
	)
	if err != nil {
		t.Fatalf("scanRemoteTypedColumnPartMatches(apple): %v", err)
	}
	if !handled || partRows != len(rawStatuses) {
		t.Fatalf("handled=%v partRows=%d want true, %d", handled, partRows, len(rawStatuses))
	}
	wantMask := uint64((1 << 1) | (1 << 4))
	if len(matches) != 1 || matches[0] != wantMask {
		t.Fatalf("matches=%b want %b", matches, wantMask)
	}

	// Missing value returns nil bitset and handled=true.
	matchesNone, partRowsNone, handledNone, err := scanRemoteTypedColumnPartMatches(
		context.Background(),
		remoteHNSWDeclaredFilterSpec{
			colName: "status",
			strVal:  "nonexistent",
		},
		partInfo,
	)
	if err != nil {
		t.Fatalf("scanRemoteTypedColumnPartMatches(nonexistent): %v", err)
	}
	if !handledNone || partRowsNone != len(rawStatuses) || matchesNone != nil {
		t.Fatalf("nonexistent: handled=%v partRows=%d matches=%v", handledNone, partRowsNone, matchesNone)
	}
}

func TestPFORCollectionQueryReadyExecution(t *testing.T) {
	rawEvents := []string{"post", "like", "post", "repost", "post", "like"}
	eventDict, eventCodes, err := typedcolumn.AssignFrequencyOrderedCodes(rawEvents)
	if err != nil {
		t.Fatalf("AssignFrequencyOrderedCodes(event): %v", err)
	}
	rawKinds := []string{"commit", "commit", "identity", "commit", "commit", "identity"}
	kindDict, kindCodes, err := typedcolumn.AssignFrequencyOrderedCodes(rawKinds)
	if err != nil {
		t.Fatalf("AssignFrequencyOrderedCodes(kind): %v", err)
	}

	ids := []int64{0, 1, 2, 3, 4, 5}
	timeUS := []int64{100, 200, 300, 400, 500, 600}
	eventI64 := make([]int64, len(eventCodes))
	for i, c := range eventCodes {
		eventI64[i] = int64(c)
	}
	kindI64 := make([]int64, len(kindCodes))
	for i, c := range kindCodes {
		kindI64[i] = int64(c)
	}
	toMap := func(vals []string) map[string]int64 {
		m := make(map[string]int64, len(vals))
		for i, s := range vals {
			m[s] = int64(i)
		}
		return m
	}

	opts := typedcolumn.Options{
		SchemaVersion: 1,
		SchemaMode:    typedcolumn.ColumnSchemaFixed,
		Columns: []typedcolumn.ColumnDefinition{
			{Name: "id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone},
			{Name: "event", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingUint32PFOR, Compression: typedcolumn.CompressionNone, Cardinality: uint32(len(eventDict))},
			{Name: "kind", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingUint32PFOR, Compression: typedcolumn.CompressionNone, Cardinality: uint32(len(kindDict))},
			{Name: "time_us", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone},
		},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
		SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: "id"}}},
		PartPolicy:        typedcolumn.ColumnPartPolicy{RowsPerGranule: 3},
	}
	part, err := typedcolumn.BuildColumnPart(7004, opts, typedcolumn.Batch{
		Rows: len(ids),
		Columns: map[string][]int64{
			"id":      ids,
			"event":   eventI64,
			"kind":    kindI64,
			"time_us": timeUS,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	image, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			"event": toMap(eventDict),
			"kind":  toMap(kindDict),
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	identity := typedcolumn.QueryReadyBaseIdentity{
		Generation: 1,
		SchemaHash: sha256.Sum256([]byte("pfor-query-ready-v1")),
	}
	built, err := typedcolumn.BuildQueryReadyBaseGeneration(identity, []typedcolumn.QueryReadyBasePartInput{{
		SourceGeneration: 1,
		Image:            image,
	}})
	if err != nil {
		t.Fatalf("BuildQueryReadyBaseGeneration: %v", err)
	}
	base, err := typedcolumn.OpenQueryReadyBaseGeneration(built.Bytes, identity)
	if err != nil {
		t.Fatalf("OpenQueryReadyBaseGeneration: %v", err)
	}
	reader, err := typedcolumn.NewQueryReadyBaseDeltaReader(base, nil, typedcolumn.QueryReadyBaseDeltaOptions{SnapshotGeneration: 1})
	if err != nil {
		t.Fatalf("NewQueryReadyBaseDeltaReader: %v", err)
	}

	op, err := typedcolumn.PrepareQueryReadyOperator(reader, typedcolumn.QueryReadyOperatorRequest{
		Kind:        typedcolumn.QueryReadyOperatorGroupCount,
		GroupColumn: "event",
		Predicates: []typedcolumn.QueryReadyStringPredicate{
			{Column: "kind", Values: []string{"commit"}},
		},
	})
	if err != nil {
		t.Fatalf("PrepareQueryReadyOperator: %v", err)
	}
	res, err := op.Run()
	if err != nil {
		t.Fatalf("op.Run: %v", err)
	}
	// Commit rows: 0(post), 1(like), 3(repost), 4(post) -> post:2, like:1, repost:1.
	gotCounts := make(map[string]int, len(res.Groups))
	for _, g := range res.Groups {
		gotCounts[g.Key] = g.Count
	}
	if gotCounts["post"] != 2 || gotCounts["like"] != 1 || gotCounts["repost"] != 1 || len(gotCounts) != 3 {
		t.Fatalf("unexpected group counts=%v want post:2 like:1 repost:1", gotCounts)
	}
}

func TestPFORCollectionFrequencyOrderedLexicalGuardsFailClosed(t *testing.T) {
	// Block 0 (rows 0..3): all "zebra" -> code 0 (most frequent, 4 rows)
	// Block 1 (rows 4..5): all "apple" -> code 1 (less frequent, 2 rows)
	// Frequency order: dict = ["zebra", "apple"], so code 0 > code 1 lexically!
	rawStatuses := []string{"zebra", "zebra", "zebra", "zebra", "apple", "apple"}
	dict, codes, err := typedcolumn.AssignFrequencyOrderedCodes(rawStatuses)
	if err != nil {
		t.Fatalf("AssignFrequencyOrderedCodes: %v", err)
	}
	if dict[0] != "zebra" || dict[1] != "apple" {
		t.Fatalf("expected frequency-ordered dict=[zebra apple], got %v", dict)
	}
	ids := []int64{0, 1, 2, 3, 4, 5}
	scores := []int64{10, 20, 30, 40, 50, 60}

	part, image, fields, schemaVer := buildTestPFORPartAndImage(
		t, 7005, 4, ids, dict, codes, scores, typedcolumn.EncodingRawInt64, false,
	)
	// Existing adapter image decoder rejects unsorted dictionaries (DictionaryOrdered semantics preserved).
	if _, err := typedColumnAdapterPartFromImage(typedColumnAdapterOptions{
		SchemaVersion: schemaVer,
		Fields:        fields,
	}, image); err == nil {
		t.Fatalf("expected typedColumnAdapterPartFromImage to reject unsorted frequency-ordered dictionary")
	}

	// Build an in-memory adapter part with the frequency-ordered PFOR dictionary to verify
	// all zone/TopK/always-true lexical-order pruning guards fail closed.
	dictMap := map[string]int64{"zebra": 0, "apple": 1}
	adapterPart := &typedColumnAdapterPart{
		Part: part,
		Columns: []typedColumnAdapterColumn{
			{
				Field:                  fields[0],
				Definition:             part.Columns["status"].Definition,
				Dictionary:             dictMap,
				DictionaryValuesByCode: dict,
			},
			{
				Field:      fields[1],
				Definition: part.Columns["score"].Definition,
			},
		},
		Dictionary: map[string]map[string]int64{"status": dictMap},
	}

	// Verify DictionaryOrdered is false in the image layout contract.
	for _, sec := range image.Sections {
		if sec.Kind == typedcolumn.ColumnPartImageSectionLayoutContract {
			contract, err := typedcolumn.DecodeColumnPartLayoutContract(image.Bytes[sec.Offset : sec.Offset+sec.Length])
			if err != nil {
				t.Fatalf("DecodeColumnPartLayoutContract: %v", err)
			}
			if colContract, ok := contract.Column("status"); ok && colContract.DictionaryOrdered {
				t.Fatalf("expected DictionaryOrdered=false in LayoutContract")
			}
		}
	}

	// 1. Equality pruning STILL works on frequency-ordered PFOR dictionaries.
	keepEq, keptEq, totalEq, activeEq := typedColumnAdapterComputeBlockMask(adapterPart, []ColumnZonePredicate{
		{Column: "status", Op: ColumnZoneOpEq, IsString: true, StrVal: "apple"},
	})
	if !activeEq || totalEq != 2 || keptEq != 1 || keepEq[0] || !keepEq[1] {
		t.Fatalf("Eq(apple) pruning: active=%v total=%d kept=%d mask=%v want [false true]", activeEq, totalEq, keptEq, keepEq)
	}

	// 2. Lexical range pruning (< "mango") MUST fail closed (must NOT prune Block 1 which has "apple").
	keepLt, _, _, activeLt := typedColumnAdapterComputeBlockMask(adapterPart, []ColumnZonePredicate{
		{Column: "status", Op: ColumnZoneOpLt, IsString: true, StrVal: "mango"},
	})
	if activeLt {
		t.Fatalf("Lt(mango) unexpectedly pruned unsorted PFOR dict: mask=%v", keepLt)
	}

	// 3. Lexical range pruning (> "mango") MUST fail closed (must NOT prune Block 0 which has "zebra").
	keepGt, _, _, activeGt := typedColumnAdapterComputeBlockMask(adapterPart, []ColumnZonePredicate{
		{Column: "status", Op: ColumnZoneOpGt, IsString: true, StrVal: "mango"},
	})
	if activeGt {
		t.Fatalf("Gt(mango) unexpectedly pruned unsorted PFOR dict: mask=%v", keepGt)
	}

	// 4. TopK string cutoff MUST fail closed on unsorted PFOR dict.
	topK := &ColumnTopKBound{Column: "status", IsString: true, Desc: false}
	topK.UpdateString("mango")
	keepTopK, _, _, activeTopK := typedColumnAdapterComputeBlockMaskWithTopK(adapterPart, nil, topK, true)
	if activeTopK {
		t.Fatalf("TopK(mango) unexpectedly pruned unsorted PFOR dict: mask=%v", keepTopK)
	}

	// 5. Block always-true mask for lexical predicate MUST fail closed on unsorted PFOR dict,
	// including a mixed-code granule whose numeric code endpoints ("apple"=0, "banana"=2)
	// are both < "mango" while an interior code ("zebra"=1) is > "mango".
	var scratch []bool
	maskB0, _ := typedColumnAdapterComputeBlockAlwaysTrueMask(
		adapterPart,
		[]ColumnZonePredicate{{Column: "status", Op: ColumnZoneOpLt, IsString: true, StrVal: "mango"}},
		0, nil, 0, &scratch,
	)
	if maskB0 != 0 {
		t.Fatalf("block 0 (zebra) falsely marked always-true for status < mango: mask=%b", maskB0)
	}
	mixedDict := []string{"apple", "zebra", "banana"} // code 0="apple", 1="zebra", 2="banana"
	mixedCodes := []uint32{0, 1, 2, 0}
	mixedPart, _, mixedFields, _ := buildTestPFORPartAndImage(
		t, 7007, 4, []int64{0, 1, 2, 3}, mixedDict, mixedCodes, []int64{1, 2, 3, 4}, typedcolumn.EncodingRawInt64, false,
	)
	mixedDictMap := map[string]int64{"apple": 0, "zebra": 1, "banana": 2}
	mixedCol := typedColumnAdapterColumn{
		Field:      mixedFields[0],
		Definition: mixedPart.Columns["status"].Definition,
		Dictionary: mixedDictMap,
	}
	mixedCol.setDictionaryValuesByCode(mixedDict, false)
	mixedAdapterPart := &typedColumnAdapterPart{
		Part: mixedPart,
		Columns: []typedColumnAdapterColumn{
			mixedCol,
			{Field: mixedFields[1], Definition: mixedPart.Columns["score"].Definition},
		},
		Dictionary: map[string]map[string]int64{"status": mixedDictMap},
	}
	gMixed := mixedPart.Columns["status"].Blocks[0].Granule
	if !gMixed.HasMinMax || gMixed.Min != 0 || gMixed.Max != 2 {
		t.Fatalf("mixed granule min/max=(%d,%d) want (0,2)", gMixed.Min, gMixed.Max)
	}
	maskMixed, _ := typedColumnAdapterComputeBlockAlwaysTrueMask(
		mixedAdapterPart,
		[]ColumnZonePredicate{{Column: "status", Op: ColumnZoneOpLt, IsString: true, StrVal: "mango"}},
		0, nil, 0, &scratch,
	)
	if maskMixed != 0 {
		t.Fatalf("mixed-code granule (min=0:apple, max=2:banana, interior=1:zebra) falsely marked always-true for status < mango: mask=%b", maskMixed)
	}

	// 6. typedColumnAdapterStringDictMinMax returns true lexical min/max ("apple", "zebra").
	statusCol, ok := adapterPart.columnByName("status")
	if !ok {
		t.Fatalf("missing status column")
	}
	minStr, maxStr, okMM := typedColumnAdapterStringDictMinMax(statusCol)
	if !okMM || minStr != "apple" || maxStr != "zebra" {
		t.Fatalf("StringDictMinMax=(%q, %q, %v) want (apple, zebra, true)", minStr, maxStr, okMM)
	}

	// 7. LookupDictCode works even when only DictionaryValuesByCode is populated (no forward map).
	valuesOnlyCol := statusCol
	valuesOnlyCol.Dictionary = nil
	valuesOnlyCol.cachedProjectedDict = nil
	if code, found := typedColumnAdapterLookupDictCode(valuesOnlyCol, "apple"); !found || code != 1 {
		t.Fatalf("LookupDictCode(apple)=(%d, %v) want (1, true)", code, found)
	}
	if _, _, _, okLB := typedColumnAdapterStringDictLowerBound(valuesOnlyCol, "mango"); okLB {
		t.Fatalf("expected StringDictLowerBound to fail closed on unsorted DictionaryValuesByCode")
	}
	valuesOnlyCol.setDictionaryValuesByCode(dict, false)
	if valuesOnlyCol.dictValuesOrder != typedColumnAdapterDictOrderUnsorted || valuesOnlyCol.dictValuesSorted() {
		t.Fatalf("expected cached unsorted state for frequency-ordered dict, got order=%d sorted=%v", valuesOnlyCol.dictValuesOrder, valuesOnlyCol.dictValuesSorted())
	}
}

type pforRecordingReaderAt struct {
	mu     sync.Mutex
	r      io.ReaderAt
	ranges [][2]int64
}

func (s *pforRecordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	s.ranges = append(s.ranges, [2]int64{off, off + int64(len(p))})
	s.mu.Unlock()
	return s.r.ReadAt(p, off)
}

func TestPFORCollectionConstantGranuleSkipPayload(t *testing.T) {
	// Use enough rows so __primary_id (>96 KiB) pushes the constant EncodingUint32PFOR
	// ("steady") and EncodingInt64RLE (4242) column data sections well past the initial
	// 64 KiB point-read prefix prefetch.
	const rows = 12000
	ids := make([]int64, rows)
	scores := make([]int64, rows)
	codes := make([]uint32, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i)
		scores[i] = 4242
		codes[i] = 0
	}
	dict := []string{"steady"}

	part, image, fields, schemaVer := buildTestPFORPartAndImage(
		t, 7006, 4000, ids, dict, codes, scores, typedcolumn.EncodingInt64RLE, false,
	)

	// Sanity-check that both columns have constant granules with HasMinMax && Min == Max.
	for _, name := range []string{"status", "score"} {
		col := part.Columns[name]
		if len(col.Blocks) == 0 {
			t.Fatalf("column %q has no blocks", name)
		}
		g := col.Blocks[0].Granule
		if !g.HasMinMax || g.Min != g.Max || g.NullCount != 0 || g.DefaultCount != 0 {
			t.Fatalf("column %q granule not constant: HasMinMax=%v Min=%d Max=%d Null=%d Default=%d",
				name, g.HasMinMax, g.Min, g.Max, g.NullCount, g.DefaultCount)
		}
	}

	// Corrupt the on-disk payload bytes for "status" (EncodingUint32PFOR) and "score" (EncodingInt64RLE)
	// and verify both data sections sit beyond the 64 KiB prefix.
	corrupted := append([]byte(nil), image.Bytes...)
	parsed, err := typedcolumn.ParseColumnPartImageManifest(corrupted, len(corrupted))
	if err != nil {
		t.Fatalf("ParseColumnPartImageManifest: %v", err)
	}
	type byteSpan struct {
		col   string
		start int64
		end   int64
	}
	var forbidden []byteSpan
	for _, sec := range parsed.Sections {
		if sec.Kind == typedcolumn.ColumnPartImageSectionColumnData && (sec.Column == "status" || sec.Column == "score") {
			if sec.Offset < 64*1024 {
				t.Fatalf("column %q data section offset=%d is inside 64 KiB prefix; increase fixture size", sec.Column, sec.Offset)
			}
			for i := 0; i < sec.Length; i++ {
				corrupted[sec.Offset+i] = 0xFF
			}
			forbidden = append(forbidden, byteSpan{
				col:   sec.Column,
				start: int64(sec.Offset),
				end:   int64(sec.Offset + sec.Length),
			})
		}
	}
	if len(forbidden) != 2 {
		t.Fatalf("expected 2 constant column data sections (status, score), got %d", len(forbidden))
	}

	// Register a recording spy reader via remotecolumn so every range read is captured.
	rootDir := t.TempDir()
	const namespace = "pfor_skip"
	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1TypedColumnPart,
		Namespace:  namespace,
		Generation: 1,
		PartID:     7006,
		FileID:     1,
		Offset:     0,
		Length:     int64(len(corrupted)),
		Checksum:   crc32.Checksum(corrupted, crc32.MakeTable(crc32.Castagnoli)),
	}
	segPath, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(segPath), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(segPath, corrupted, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	spy := &pforRecordingReaderAt{r: bytes.NewReader(corrupted)}
	unreg := remotecolumn.Register(segPath, int64(len(corrupted)), spy, nil)
	defer unreg()

	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, namespace, ColumnAssetReadIntegritySkipChecksums)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer readCache.close()

	opts := typedColumnAdapterOptions{
		SchemaVersion: schemaVer,
		Fields:        fields,
	}

	for _, targetID := range []int{0, 3999, 4000, 11999} {
		vals, handled, err := typedColumnPartPointValuesFromRangeReaderWithDictCache(
			opts,
			ref,
			&readCache,
			targetID,
			[]bool{true, true},
			nil,
			nil,
		)
		if err != nil {
			t.Fatalf("point read primaryID=%d failed (skipPayload may not have fired): %v", targetID, err)
		}
		if !handled {
			t.Fatalf("point read primaryID=%d returned handled=false", targetID)
		}
		if len(vals) != 2 {
			t.Fatalf("point read primaryID=%d len(vals)=%d want 2", targetID, len(vals))
		}
		if vals[0].String != "steady" {
			t.Fatalf("primaryID=%d status=%q want %q", targetID, vals[0].String, "steady")
		}
		if vals[1].Int64 != 4242 {
			t.Fatalf("primaryID=%d score=%d want 4242", targetID, vals[1].Int64)
		}
	}

	spy.mu.Lock()
	recorded := append([][2]int64(nil), spy.ranges...)
	spy.mu.Unlock()
	if len(recorded) == 0 {
		t.Fatalf("expected recording spy to observe range reads")
	}
	for _, r := range recorded {
		for _, f := range forbidden {
			if r[0] < f.end && r[1] > f.start {
				t.Fatalf("point read range [%d,%d) overlapped constant %q payload [%d,%d)", r[0], r[1], f.col, f.start, f.end)
			}
		}
	}
}
