package collections

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/columnsemantics"
	"treedb.dev/internal/typedcolumn"
	"treedb.dev/internal/typedkernel"
)

func TestTypedColumnStringScanEqualityPredicate1785(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	// Two generations exercise per-part dictionary resolution: "like" is code 0
	// in the first part (like/share) and code 1 in the second (alpha/like).
	insertTypedColumnStringScanRows1785(t, col, []string{"like", "share"})
	insertTypedColumnStringScanRows1785(t, col, []string{"alpha", "like"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "like"})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, result, []string{"like", "like"})
	if result.Diagnostics.Fallback || result.Diagnostics.DirectTypedColumnAssetReads == 0 || result.Diagnostics.RowMaterializations != 0 {
		t.Fatalf("diagnostics=%+v want direct typed-column path without reconstruction", result.Diagnostics)
	}
	if result.Diagnostics.RowsScanned != 4 || result.Diagnostics.RowsMatched != 2 || result.Diagnostics.CodesMatched != 2 {
		t.Fatalf("diagnostics=%+v want rows scanned=4 matched=2 codes=2", result.Diagnostics)
	}
	if result.Diagnostics.DictionaryBytesDecoded == 0 || result.Diagnostics.DecodedHeapCopyBytes == 0 {
		t.Fatalf("diagnostics=%+v want dictionary and code/id block decodes", result.Diagnostics)
	}
	for _, row := range result.Rows {
		if len(row.DocumentID) == 0 || row.PartID != columnPhysicalRowAssetPartID {
			t.Fatalf("row=%+v want physical row asset identity and document id", row)
		}
	}
}

func TestTypedColumnStringScanVerifyIntegrityUsesFullTypedAsset1846(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"like", "share", "like"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "like", ColumnAssetReadIntegrity: ColumnAssetReadIntegrityVerify})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, result, []string{"like", "like"})
	if result.Diagnostics.FullAssetReads == 0 || result.Diagnostics.FullAssetReads != result.Diagnostics.DirectTypedColumnAssetReads {
		t.Fatalf("diagnostics=%+v want verify mode to read/checksum full typed-column assets", result.Diagnostics)
	}
	if result.Diagnostics.KernelBlocks == 0 || result.Diagnostics.RowMaterializations != 0 || result.Diagnostics.DocumentMaterializations != 0 {
		t.Fatalf("diagnostics=%+v want prepared dictionary kernel without row/document materialization", result.Diagnostics)
	}
}

func TestTypedColumnStringScanInListCategoryPreparedDictionary1846(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"like", "share", "comment"})
	insertTypedColumnStringScanRows1785(t, col, []string{"alpha", "comment", "like"})

	inList, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Kind: TypedColumnStringPredicateInList, Values: []string{"like", "comment"}})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan in-list: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, inList, []string{"like", "comment", "comment", "like"})
	if inList.Diagnostics.KernelBlocks == 0 || inList.Diagnostics.CodesMatched != 4 || inList.Diagnostics.RowMaterializations != 0 {
		t.Fatalf("in-list diagnostics=%+v want prepared dictionary-code kernels without string materialization", inList.Diagnostics)
	}

	category, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Kind: TypedColumnStringPredicateCategory, Values: []string{"share", "alpha"}})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan category: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, category, []string{"share", "alpha"})
	if category.Diagnostics.KernelBlocks == 0 || category.Diagnostics.CodesMatched != 2 {
		t.Fatalf("category diagnostics=%+v want dictionary-code kernel path", category.Diagnostics)
	}
}

func TestTypedColumnStringScanInListEmptyStringUsesValues1846(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"", "like", "comment"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Kind: TypedColumnStringPredicateInList, Values: []string{"", "comment"}})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan empty-string in-list: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, result, []string{"", "comment"})

	_, err = col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Kind: TypedColumnStringPredicateInList, Value: "like"})
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "uses Values") {
		t.Fatalf("Value-form in-list err=%v want explicit Values-only rejection", err)
	}
}

func TestTypedColumnStringScanVisibilityDeleteComposition1846(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"like", "share", "like"})
	if deleted, err := col.DeleteDocument([]byte("e000002_like")); err != nil || !deleted {
		t.Fatalf("DeleteDocument deleted=%v err=%v", deleted, err)
	}

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "like"})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, result, []string{"like"})
	if result.Diagnostics.MutationParts == 0 || result.Diagnostics.SelectionCompositions == 0 {
		t.Fatalf("diagnostics=%+v want latest-row visibility/delete composition", result.Diagnostics)
	}
	if len(result.Rows) != 1 || string(result.Rows[0].DocumentID) != "e000000_like" {
		t.Fatalf("rows=%+v want only non-deleted like", result.Rows)
	}
}

func TestTypedColumnStringScanLexicalPrefixUnsupported1846(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"apple", "banana"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Kind: TypedColumnStringPredicatePrefix, Prefix: "a"})
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "dictionary_order_unproven") {
		t.Fatalf("prefix err=%v want dictionary-order fallback", err)
	}
	if !result.Diagnostics.Fallback || result.Diagnostics.DirectTypedColumnAssetReads != 0 || result.Diagnostics.KernelBlocks != 0 || len(result.Rows) != 0 {
		t.Fatalf("result=%+v want unsafe lexical prefix rejected before numeric code scan", result)
	}
}

func TestTypedColumnStringScanUnknownKindFailsFast1846(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"apple", "banana"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Kind: TypedColumnStringPredicateScanKind("contains"), Value: "a"})
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "unsupported kind") {
		t.Fatalf("unknown kind err=%v want explicit unsupported kind", err)
	}
	if len(result.Rows) != 0 || result.Diagnostics.DirectTypedColumnAssetReads != 0 || result.Diagnostics.KernelBlocks != 0 {
		t.Fatalf("result=%+v want fail-fast before prepared scan", result)
	}
}

func TestTypedColumnStringScanNoMatchAllPruned1785(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"alpha", "beta"})
	insertTypedColumnStringScanRows1785(t, col, []string{"gamma", "delta"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "missing"})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan: %v", err)
	}
	if len(result.Rows) != 0 || result.Diagnostics.RowsMatched != 0 || result.Diagnostics.RowsScanned != 0 {
		t.Fatalf("result=%+v diagnostics=%+v want all pruned no match", result.Rows, result.Diagnostics)
	}
	if result.Diagnostics.PartsPruned != 2 || result.Diagnostics.BlocksDecoded != 0 || result.Diagnostics.DirectTypedColumnAssetReads != 2 {
		t.Fatalf("diagnostics=%+v want dictionary-absent part pruning", result.Diagnostics)
	}
	if result.Diagnostics.DictionaryBytesDecoded == 0 {
		t.Fatalf("diagnostics=%+v want per-part dictionary decode accounting", result.Diagnostics)
	}
}

func TestTypedColumnStringScanNullableTypedColumnUnsupportedFailsClosed1785(t *testing.T) {
	d := openTypedColumnInt64ScanDB(t)
	defer func() { _ = d.Close() }()
	cfg := testColumnStoreConfig(nil)
	cfg.Columns = []ColumnStoreColumn{{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Nullable: true, Owner: TypedStorageOwnerColumnPart}}
	cfg.SortKey = nil
	cfg.AggregateMetadata = nil
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "like"})
	if !errors.Is(err, ErrColumnQueryPlanUnsupported) || !strings.Contains(err.Error(), "nullable=true") {
		t.Fatalf("RunTypedColumnStringPredicateScan err=%v want unsupported nullable typed-column string", err)
	}
	if result.Diagnostics.Fallback || result.Diagnostics.RowMaterializations != 0 || result.Diagnostics.FallbackReads != 0 || len(result.Rows) != 0 {
		t.Fatalf("result=%+v want fail-closed without document fallback/materialization", result)
	}
}

func TestTypedColumnStringScanNoDocumentReconstructionDiagnostics1785(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"alpha", "beta", "beta"})

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "beta"})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, result, []string{"beta", "beta"})
	diag := result.Diagnostics
	if diag.Fallback || diag.RowMaterializations != 0 || diag.DocumentMaterializations != 0 || diag.DocumentReconstructions != 0 {
		t.Fatalf("diagnostics=%+v want no document fallback or row/document reconstruction", diag)
	}
	if diag.PhysicalRowIDLookups == 0 || diag.PhysicalRowAssetReads == 0 {
		t.Fatalf("diagnostics=%+v want physical row id lookup only after matches", diag)
	}
}

func TestTypedColumnStringScanCorruptTypedColumnAssetFailsClosed1785(t *testing.T) {
	d, col := setupTypedColumnStringScanCollection1785(t)
	defer func() { _ = d.Close() }()
	insertTypedColumnStringScanRows1785(t, col, []string{"alpha", "beta", "beta"})
	refs := typedColumnPartRefs1755(columnManifestAssetRefsForCollectionM12A(t, d, col))
	if len(refs) != 1 {
		t.Fatalf("typed refs=%+v want one", refs)
	}
	corruptTypedColumnAssetPayload1755(t, d, refs[0])

	result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "beta"})
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("RunTypedColumnStringPredicateScan corrupt err=%v want checksum failure", err)
	}
	if result.Diagnostics.Fallback || result.Diagnostics.RowMaterializations != 0 || result.Diagnostics.DocumentMaterializations != 0 || result.Diagnostics.DocumentReconstructions != 0 || len(result.Rows) != 0 {
		t.Fatalf("result=%+v want fail-closed without document fallback/materialization", result)
	}
}

func TestTypedColumnStringScanReopen1785(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d := openCollectionCommandWALDB(t, dir)
	cfg := testColumnStoreConfig(nil)
	cfg.Columns = []ColumnStoreColumn{
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerRowAsset},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = nil
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	insertTypedColumnStringScanRows1785(t, col, []string{"alpha", "beta", "gamma", "beta"})
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopened.Close() }()
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection reopened: %v", err)
	}
	result, err := reopenedCol.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{Column: "kind", Value: "beta"})
	if err != nil {
		t.Fatalf("RunTypedColumnStringPredicateScan reopened: %v", err)
	}
	assertTypedColumnStringScanValues1785(t, result, []string{"beta", "beta"})
	if result.Diagnostics.DirectTypedColumnAssetReads == 0 || result.Diagnostics.DictionaryBytesDecoded == 0 || result.Diagnostics.MappedBytes+result.Diagnostics.HeapCopyBytes == 0 {
		t.Fatalf("diagnostics=%+v want durable typed_column_part dictionary reads after reopen", result.Diagnostics)
	}
}

func setupTypedColumnStringScanCollection1785(tb testing.TB) (*backenddb.DB, *Collection) {
	tb.Helper()
	d := openTypedColumnInt64ScanDB(tb)
	cfg := testColumnStoreConfig(nil)
	cfg.Columns = []ColumnStoreColumn{
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerRowAsset},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = nil
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}
	return d, col
}

func insertTypedColumnStringScanRows1785(tb testing.TB, col *Collection, values []string) {
	tb.Helper()
	ids := make([][]byte, len(values))
	docs := make([][]byte, len(values))
	for i, value := range values {
		ids[i] = []byte(fmt.Sprintf("e%06d_%s", i, value))
		docs[i] = []byte(fmt.Sprintf(`{"kind":%q,"time_us":%d}`, value, i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		tb.Fatalf("InsertBatch: %v", err)
	}
}

func assertTypedColumnStringScanValues1785(t *testing.T, result TypedColumnStringPredicateScanResult, want []string) {
	t.Helper()
	got := make([]string, len(result.Rows))
	for i, row := range result.Rows {
		got[i] = row.Value
	}
	sort.Strings(got)
	want = append([]string(nil), want...)
	sort.Strings(want)
	if len(got) != len(want) {
		t.Fatalf("values=%v want %v diagnostics=%+v", got, want, result.Diagnostics)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("values=%v want %v diagnostics=%+v", got, want, result.Diagnostics)
		}
	}
}

func TestTypedColumnContiguousCodeRangeHelper(t *testing.T) {
	tests := []struct {
		name     string
		codes    []uint32
		wantLow  uint32
		wantHigh uint32
		wantOK   bool
	}{
		{name: "nil", codes: nil, wantOK: false},
		{name: "empty", codes: []uint32{}, wantOK: false},
		{name: "single", codes: []uint32{3}, wantOK: false},
		{name: "two_contiguous", codes: []uint32{0, 1}, wantLow: 0, wantHigh: 1, wantOK: true},
		{name: "multi_contiguous", codes: []uint32{2, 3, 4, 5}, wantLow: 2, wantHigh: 5, wantOK: true},
		{name: "gap", codes: []uint32{1, 3}, wantOK: false},
		{name: "late_gap", codes: []uint32{0, 1, 2, 4}, wantOK: false},
		{name: "duplicate", codes: []uint32{1, 1, 2}, wantOK: false},
		{name: "descending", codes: []uint32{3, 2, 1}, wantOK: false},
		{name: "max_uint32_wrap", codes: []uint32{^uint32(0), 0}, wantOK: false},
		{name: "near_max_uint32", codes: []uint32{^uint32(0) - 1, ^uint32(0)}, wantLow: ^uint32(0) - 1, wantHigh: ^uint32(0), wantOK: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			low, high, ok := typedColumnContiguousCodeRange(tc.codes)
			if ok != tc.wantOK || low != tc.wantLow || high != tc.wantHigh {
				t.Fatalf("typedColumnContiguousCodeRange(%v)=(%d,%d,%v) want (%d,%d,%v)", tc.codes, low, high, ok, tc.wantLow, tc.wantHigh, tc.wantOK)
			}
		})
	}
}

func TestTypedColumnStringScanContiguousCodeRangeDispatchParity(t *testing.T) {
	d := openTypedColumnInt64ScanDB(t)
	defer func() { _ = d.Close() }()
	cfg := testColumnStoreConfig(nil)
	cfg.Columns = []ColumnStoreColumn{
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerRowAsset},
	}
	cfg.SortKey = nil
	cfg.AggregateMetadata = nil
	// Keep EncodingLowCardinalityUint32 so the fused AVX2
	// SelectDictionaryCodeRange fast path is deterministically exercised.
	cfg.TypedColumnCompression = TypedColumnCompressionMinLZ
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "events", Options: CollectionOptions{ColumnStore: cfg}}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert enough rows (> 64) across 6 distinct string values so the AVX2
	// range-selection path and scalar tail are both exercised.
	alphabet := []string{"alpha", "beta", "delta", "epsilon", "gamma", "zeta"}
	values := make([]string, 137)
	for i := range values {
		values[i] = alphabet[i%len(alphabet)]
	}
	insertTypedColumnStringScanRows1785(t, col, values)

	// Contiguous sorted values ("beta", "delta", "epsilon") resolve to a
	// contiguous code interval in the sorted part dictionary and dispatch via
	// SelectDictionaryCodeRange; non-contiguous values dispatch via
	// SelectDictionaryCodesIn.
	contiguousQuery := []string{"beta", "delta", "epsilon"}
	nonContiguousQuery := []string{"alpha", "delta", "zeta"}
	singleQuery := []string{"gamma"}

	for _, tc := range []struct {
		name   string
		query  []string
		expect map[string]bool
	}{
		{name: "contiguous_range", query: contiguousQuery, expect: map[string]bool{"beta": true, "delta": true, "epsilon": true}},
		{name: "non_contiguous_in", query: nonContiguousQuery, expect: map[string]bool{"alpha": true, "delta": true, "zeta": true}},
		{name: "single_code", query: singleQuery, expect: map[string]bool{"gamma": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want []string
			for _, v := range values {
				if tc.expect[v] {
					want = append(want, v)
				}
			}
			result, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{
				Column: "kind",
				Kind:   TypedColumnStringPredicateInList,
				Values: tc.query,
			})
			if err != nil {
				t.Fatalf("RunTypedColumnStringPredicateScan(%s): %v", tc.name, err)
			}
			assertTypedColumnStringScanValues1785(t, result, want)
			if result.Diagnostics.Fallback || result.Diagnostics.KernelBlocks == 0 || result.Diagnostics.RowMaterializations != 0 {
				t.Fatalf("diagnostics=%+v want direct kernel path without fallback/materialization", result.Diagnostics)
			}
		})
	}

	// Directly verify scanTypedColumnStringPreparedPartWithVisibility with a
	// contiguous codes slice matches SelectDictionaryCodesIn row-for-row.
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithSidecars(columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		t.Fatalf("prepareColumnPhysicalScanSnapshotViewWithSidecars: %v", err)
	}
	if len(view.TypedColumnPartRefs) != 1 || len(view.AssetRefs) != 1 {
		t.Fatalf("typed=%d physical=%d want 1 each", len(view.TypedColumnPartRefs), len(view.AssetRefs))
	}
	typedRef := view.TypedColumnPartRefs[0]
	physical := view.AssetRefs[0]
	viewCfg := view.FullConfig
	if !viewCfg.Enabled {
		viewCfg = view.Config
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(view.ColumnAssetRootDir, view.AssetNamespace, ColumnAssetReadIntegrity(""))
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = readCache.close() }()
	var diag TypedColumnStringPredicateScanDiagnostics
	readRange := func(offset int, length int, section bool) ([]byte, error) {
		return typedColumnStringReadRange(&readCache, typedRef.Ref, offset, length, section, &diag)
	}
	fields := columnStoreTypedColumnPartFields(viewCfg)
	adapterColumn, ok, err := typedColumnStringPredicateAdapterColumn(fields, "kind")
	if err != nil || !ok {
		t.Fatalf("typedColumnStringPredicateAdapterColumn ok=%v err=%v", ok, err)
	}
	requests := typedColumnStringPreparedColumnRequests(adapterColumn, columnsemantics.OpInList)
	preparedPart, _, err := typedColumnPreparePartStateFromRangesWithOptions(typedRef.Ref, physical.Ref, typedRef.Rows, physical.Rows, fields, viewCfg.SchemaHash, requests, readRange, nil, typedColumnPreparePartStateOptions{
		EvolutionConfig: columnPhysicalScanEvolutionConfig(view),
	})
	if err != nil {
		t.Fatalf("typedColumnPreparePartStateFromRangesWithOptions: %v", err)
	}
	preparedColumn := preparedPart.Columns["kind"]
	codes, valueByCode, found, err := typedColumnStringResolvePreparedCodes(preparedColumn, contiguousQuery)
	if err != nil || !found {
		t.Fatalf("typedColumnStringResolvePreparedCodes found=%v err=%v", found, err)
	}
	low, high, isContiguous := typedColumnContiguousCodeRange(codes)
	if !isContiguous || high-low+1 != uint32(len(codes)) {
		t.Fatalf("codes=%v expected contiguous range, got (%d,%d,%v)", codes, low, high, isContiguous)
	}

	var scanResult TypedColumnStringPredicateScanResult
	var scanScratch typedColumnStringPredicateScanScratch
	partPruned, err := scanTypedColumnStringPreparedPartWithVisibility(preparedPart, "kind", codes, valueByCode, typedRef.Ref.Generation, typedRef.Ref.PartID, &scanResult, nil, readRange, &scanScratch)
	if err != nil || partPruned {
		t.Fatalf("scanTypedColumnStringPreparedPartWithVisibility pruned=%v err=%v", partPruned, err)
	}

	// Compare against SelectDictionaryCodesIn on every block of the prepared part.
	var reader typedcolumn.GranuleReader
	var kernelScratch typedkernel.Scratch
	var expectedCount int
	for blockIdx := range preparedColumn.BlockPlans {
		block := &preparedColumn.BlockPlans[blockIdx]
		payload, err := readRange(block.PayloadOffset, block.PayloadLength, false)
		if err != nil {
			t.Fatalf("readRange block %d: %v", blockIdx, err)
		}
		granule := block.Granule
		granule.Payload = payload
		granule.PayloadRef = typedcolumn.PayloadRef{Kind: typedcolumn.PayloadRefInline, Length: block.PayloadLength}
		inSel, err := typedkernel.SelectDictionaryCodesIn(typedkernel.DictionaryPredicateRequest{
			Rows:       block.Descriptor.RowCount,
			Selection:  block.CandidateSelection,
			Granule:    granule,
			HasGranule: true,
			Reader:     &reader,
			Codes:      codes,
		}, &kernelScratch)
		if err != nil {
			t.Fatalf("SelectDictionaryCodesIn block %d: %v", blockIdx, err)
		}
		rangeSel, err := typedkernel.SelectDictionaryCodeRange(typedkernel.DictionaryPredicateRequest{
			Rows:       block.Descriptor.RowCount,
			Selection:  block.CandidateSelection,
			Granule:    granule,
			HasGranule: true,
			Reader:     &reader,
			LowCode:    low,
			HighCode:   high,
		}, &kernelScratch)
		if err != nil {
			t.Fatalf("SelectDictionaryCodeRange block %d: %v", blockIdx, err)
		}
		inRows := inSel.AppendRows(nil)
		rangeRows := rangeSel.AppendRows(nil)
		if len(inRows) != len(rangeRows) {
			t.Fatalf("block %d row count mismatch: range=%d in=%d", blockIdx, len(rangeRows), len(inRows))
		}
		for i := range inRows {
			if inRows[i] != rangeRows[i] {
				t.Fatalf("block %d row[%d] mismatch: range=%d in=%d", blockIdx, i, rangeRows[i], inRows[i])
			}
		}
		expectedCount += len(inRows)
	}
	if len(scanResult.Rows) != expectedCount {
		t.Fatalf("scanTypedColumnStringPreparedPartWithVisibility matched=%d want %d", len(scanResult.Rows), expectedCount)
	}
}
