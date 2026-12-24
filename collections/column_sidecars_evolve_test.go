package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func evolveSidecarOpenDB(t testing.TB, dir string) *backenddb.DB {
	t.Helper()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	return d
}

func evolveSidecarBaseColumns() []ColumnStoreColumn {
	return []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
}

func evolveSidecarAddedColumns() []ColumnStoreColumn {
	return []ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "cost_source", Path: "cost_source", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "error_group", Path: "error_group", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "latency_ms", Path: "meta.latency_ms", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
}

type evolveSidecarDocSpec struct {
	rowID       int64
	tenantID    string
	kind        string
	timeUS      int64
	opName      string
	hasOpName   bool
	costSource  string
	hasCostSrc  bool
	costSrcNull bool
	errorGroup  string
	hasErrGroup bool
	latencyMS   int64
	hasLatency  bool
}

func evolveSidecarMarshalDoc(t testing.TB, format DocumentFormat, spec evolveSidecarDocSpec) []byte {
	t.Helper()
	doc := map[string]any{
		"row_id":    spec.rowID,
		"tenant_id": spec.tenantID,
		"kind":      spec.kind,
		"time_us":   spec.timeUS,
	}
	if spec.hasOpName {
		doc["op_name"] = spec.opName
	}
	if spec.costSrcNull {
		doc["cost_source"] = nil
	} else if spec.hasCostSrc {
		doc["cost_source"] = spec.costSource
	}
	if spec.hasErrGroup {
		doc["error_group"] = spec.errorGroup
	}
	if spec.hasLatency {
		doc["meta"] = map[string]any{"latency_ms": spec.latencyMS}
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal doc: %v", err)
	}
	if format == DocumentFormatTemplateV1 {
		enc, err := EncodeTemplateV1DocumentJSON(raw)
		if err != nil {
			t.Fatalf("EncodeTemplateV1DocumentJSON: %v", err)
		}
		return enc
	}
	return raw
}

func evolveSidecarDecodeStringCell(col *ProjectedColumnSlice, row int) (val string, valid bool, missing bool) {
	if col.Missing != nil && row < len(col.Missing) && col.Missing[row] {
		return "", false, true
	}
	if col.Valid != nil && row < len(col.Valid) && !col.Valid[row] {
		return "", false, false
	}
	if col.DictBytes != nil {
		code, ok := projectedColumnDictCodeAt(col, row)
		if !ok || code < 0 || code >= len(col.DictBytes) {
			return "", false, false
		}
		return string(col.DictBytes[code]), true, false
	}
	if len(col.DictOffsets) > 1 {
		code, ok := projectedColumnDictCodeAt(col, row)
		if !ok || code < 0 || code+1 >= len(col.DictOffsets) {
			return "", false, false
		}
		return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]), true, false
	}
	if col.Dict != nil {
		code, ok := projectedColumnDictCodeAt(col, row)
		if !ok || code < 0 || code >= len(col.Dict) {
			return "", false, false
		}
		return col.Dict[code], true, false
	}
	if col.Strings != nil && row < len(col.Strings) {
		return col.Strings[row], true, false
	}
	return "", false, false
}

func TestReconcileColumnSidecars_IdempotentAndConflict(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	currentDB := d
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	mgr := NewCollectionManager(d)

	// 1. Plain row collection (no column sidecars) fails closed with ErrColumnSidecarsNotEnabled.
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "plain_docs"}); err != nil {
		t.Fatalf("CreateCollection(plain_docs): %v", err)
	}
	plainCol, err := mgr.OpenCollection("plain_docs")
	if err != nil {
		t.Fatalf("OpenCollection(plain_docs): %v", err)
	}
	if added, err := plainCol.ReconcileColumnSidecars(evolveSidecarAddedColumns()); !errors.Is(err, ErrColumnSidecarsNotEnabled) || added != 0 {
		t.Fatalf("plain ReconcileColumnSidecars = (%d, %v), want (0, ErrColumnSidecarsNotEnabled)", added, err)
	}

	// 2. Shredded column store (RetainedPayload != Full) fails closed with ErrColumnSidecarsNotEnabled.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "shredded_docs",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:         true,
				Columns:         evolveSidecarBaseColumns(),
				RetainedPayload: ColumnRetainedPayloadNonColumn,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(shredded_docs): %v", err)
	}
	shreddedCol, err := mgr.OpenCollection("shredded_docs")
	if err != nil {
		t.Fatalf("OpenCollection(shredded_docs): %v", err)
	}
	if added, err := shreddedCol.ReconcileColumnSidecars(evolveSidecarAddedColumns()); !errors.Is(err, ErrColumnSidecarsNotEnabled) || added != 0 {
		t.Fatalf("shredded ReconcileColumnSidecars = (%d, %v), want (0, ErrColumnSidecarsNotEnabled)", added, err)
	}

	// 3. Collection with ColumnSidecars supports idempotent additive reconciliation & conflict rejection.
	baseCols := evolveSidecarBaseColumns()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: baseCols,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(spans): %v", err)
	}
	col, err := mgr.OpenCollection("spans")
	if err != nil {
		t.Fatalf("OpenCollection(spans): %v", err)
	}

	// Idempotent call with identical existing columns -> added == 0, err == nil.
	if added, err := col.ReconcileColumnSidecars(baseCols); err != nil || added != 0 {
		t.Fatalf("idempotent ReconcileColumnSidecars(baseCols) = (%d, %v), want (0, nil)", added, err)
	}

	// Additive call with overlap + new columns -> added == len(addedCols).
	addedCols := evolveSidecarAddedColumns()
	allCols := append(append([]ColumnStoreColumn(nil), baseCols...), addedCols...)
	if added, err := col.ReconcileColumnSidecars(allCols); err != nil || added != len(addedCols) {
		t.Fatalf("additive ReconcileColumnSidecars = (%d, %v), want (%d, nil)", added, err, len(addedCols))
	}
	if summary := col.StorageLayoutSummary(); summary.ColumnCount != len(allCols) || !summary.HasColumnSidecars {
		t.Fatalf("unexpected StorageLayoutSummary after evolve: %+v", summary)
	}

	// Re-calling with the full list is idempotent.
	if added, err := col.ReconcileColumnSidecars(allCols); err != nil || added != 0 {
		t.Fatalf("repeat ReconcileColumnSidecars(allCols) = (%d, %v), want (0, nil)", added, err)
	}

	// Conflict cases (same Name differing in Path, ValueType, Nullable, Dictionary, or Owner).
	// Include a valid new column in each batch to prove metadata is NOT mutated on conflict.
	conflictCases := []struct {
		name string
		bad  ColumnStoreColumn
	}{
		{
			name: "path_conflict",
			bad:  ColumnStoreColumn{Name: "op_name", Path: "other.op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "value_type_conflict",
			bad:  ColumnStoreColumn{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "nullable_conflict",
			bad:  ColumnStoreColumn{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "dictionary_conflict",
			bad:  ColumnStoreColumn{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: false, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "owner_conflict",
			bad:  ColumnStoreColumn{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerRowAsset},
		},
	}
	for _, tc := range conflictCases {
		t.Run(tc.name, func(t *testing.T) {
			batch := []ColumnStoreColumn{
				{Name: "should_not_commit", Path: "should_not_commit", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				tc.bad,
			}
			added, err := col.ReconcileColumnSidecars(batch)
			if !errors.Is(err, ErrColumnSidecarSchemaConflict) || added != 0 {
				t.Fatalf("ReconcileColumnSidecars(%s) = (%d, %v), want (0, ErrColumnSidecarSchemaConflict)", tc.name, added, err)
			}
			if got := col.StorageLayoutSummary().ColumnCount; got != len(allCols) {
				t.Fatalf("metadata mutated on %s: ColumnCount=%d want %d", tc.name, got, len(allCols))
			}
		})
	}

	// Reopen durability: persisted metadata retains all evolved columns.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	currentDB = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	currentDB = reopened
	reopenedCol, err := NewCollectionManager(reopened).OpenCollection("spans")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	if summary := reopenedCol.StorageLayoutSummary(); summary.ColumnCount != len(allCols) || !summary.HasColumnSidecars {
		t.Fatalf("reopen StorageLayoutSummary = %+v, want ColumnCount=%d", summary, len(allCols))
	}
	if added, err := reopenedCol.ReconcileColumnSidecars(allCols); err != nil || added != 0 {
		t.Fatalf("post-reopen idempotent ReconcileColumnSidecars = (%d, %v), want (0, nil)", added, err)
	}
}

func TestReconcileColumnSidecars_PreEvolutionDocParity(t *testing.T) {
	for _, tc := range []struct {
		name    string
		format  DocumentFormat
		sortKey []ColumnSortKey
	}{
		{name: "json_unsorted", format: DocumentFormatJSON},
		{name: "template_v1_unsorted", format: DocumentFormatTemplateV1},
		{name: "json_sorted", format: DocumentFormatJSON, sortKey: []ColumnSortKey{{Column: "time_us", Direction: ColumnSortAscending}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d := evolveSidecarOpenDB(t, dir)
			currentDB := d
			t.Cleanup(func() {
				if currentDB != nil {
					_ = currentDB.Close()
				}
			})

			mgr := NewCollectionManager(d)
			baseCols := evolveSidecarBaseColumns()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "spans",
				Options: CollectionOptions{
					DocumentFormat: tc.format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns: baseCols,
						SortKey: tc.sortKey,
					},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("spans")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Insert pre-evolution part G1 containing evolved fields in primary documents.
			const n1 = 30
			wantByRowID := make(map[int64]evolveSidecarDocSpec, n1*2)
			ids1 := make([][]byte, n1)
			docs1 := make([][]byte, n1)
			for i := 0; i < n1; i++ {
				op := "chat"
				if i%3 == 1 {
					op = "embed"
				} else if i%3 == 2 {
					op = "search"
				}
				spec := evolveSidecarDocSpec{
					rowID:       int64(i + 1),
					tenantID:    "t1",
					kind:        "span",
					timeUS:      int64(10000 - i*10), // non-monotonic to exercise sortKey permutation
					opName:      op,
					hasOpName:   true,
					costSource:  "api",
					hasCostSrc:  i%4 != 0,
					costSrcNull: i%4 == 0 && i%8 == 0,
					errorGroup:  fmt.Sprintf("err_%d", i%5),
					hasErrGroup: i%2 == 0,
					latencyMS:   int64(50 + i),
					hasLatency:  i%5 != 0,
				}
				if i%4 == 2 {
					spec.costSource = "cache"
				}
				ids1[i] = []byte(fmt.Sprintf("span-%04d", i+1))
				docs1[i] = evolveSidecarMarshalDoc(t, tc.format, spec)
				wantByRowID[spec.rowID] = spec
			}
			if _, err := col.InsertBatch(ids1, docs1); err != nil {
				t.Fatalf("InsertBatch(pre-evolution): %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush(pre-evolution): %v", err)
			}

			// Evolve schema online by adding op_name, cost_source, error_group, latency_ms.
			addedCols := evolveSidecarAddedColumns()
			added, err := col.ReconcileColumnSidecars(addedCols)
			if err != nil || added != len(addedCols) {
				t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (%d, nil)", added, err, len(addedCols))
			}

			verifyScan := func(target *Collection, label string, opts ColumnarBatchScanOptions, wantCount int, checkDocFallback func(ColumnarBatchScanStats)) {
				t.Helper()
				projCols := []string{"row_id", "kind", "op_name", "cost_source", "error_group", "latency_ms"}
				var mu sync.Mutex
				gotRows := make(map[int64]evolveSidecarDocSpec, wantCount)
				stats, err := target.ScanProjectedColumnsParallel(context.Background(), projCols, opts, func(_ int, batch *ProjectedColumnBatch) error {
					mu.Lock()
					defer mu.Unlock()
					rowIDCol := &batch.Columns[0]
					kindCol := &batch.Columns[1]
					opCol := &batch.Columns[2]
					costCol := &batch.Columns[3]
					errCol := &batch.Columns[4]
					latCol := &batch.Columns[5]
					for r := 0; r < batch.Rows; r++ {
						if batch.Visible != nil && !batch.Visible[r] {
							continue
						}
						rid := rowIDCol.Int64s[r]
						kindVal, _, _ := evolveSidecarDecodeStringCell(kindCol, r)
						opVal, opValid, opMiss := evolveSidecarDecodeStringCell(opCol, r)
						costVal, costValid, costMiss := evolveSidecarDecodeStringCell(costCol, r)
						errVal, errValid, errMiss := evolveSidecarDecodeStringCell(errCol, r)
						var latVal int64
						latValid := latCol.Valid == nil || latCol.Valid[r]
						latMiss := latCol.Missing != nil && latCol.Missing[r]
						if latValid && !latMiss {
							latVal = latCol.Int64s[r]
						}
						gotRows[rid] = evolveSidecarDocSpec{
							rowID:       rid,
							kind:        kindVal,
							opName:      opVal,
							hasOpName:   opValid && !opMiss,
							costSource:  costVal,
							hasCostSrc:  costValid && !costMiss,
							costSrcNull: !costValid && !costMiss,
							errorGroup:  errVal,
							hasErrGroup: errValid && !errMiss,
							latencyMS:   latVal,
							hasLatency:  latValid && !latMiss,
						}
					}
					return nil
				})
				if err != nil {
					t.Fatalf("%s ScanProjectedColumnsParallel: %v", label, err)
				}
				if len(gotRows) != wantCount {
					t.Fatalf("%s got %d rows, want %d (stats=%+v)", label, len(gotRows), wantCount, stats)
				}
				for rid, got := range gotRows {
					want, ok := wantByRowID[rid]
					if !ok {
						t.Fatalf("%s unexpected row_id=%d", label, rid)
					}
					if got.kind != want.kind ||
						got.hasOpName != want.hasOpName || (want.hasOpName && got.opName != want.opName) ||
						got.hasCostSrc != want.hasCostSrc || (want.hasCostSrc && got.costSource != want.costSource) ||
						got.hasErrGroup != want.hasErrGroup || (want.hasErrGroup && got.errorGroup != want.errorGroup) ||
						got.hasLatency != want.hasLatency || (want.hasLatency && got.latencyMS != want.latencyMS) {
						t.Fatalf("%s row_id=%d mismatch:\n got=%+v\nwant=%+v", label, rid, got, want)
					}
				}
				if checkDocFallback != nil {
					checkDocFallback(stats)
				}
			}

			// 1. Pre-evolution part parity (exact values via doc fallback).
			verifyScan(col, "pre_evol_default", ColumnarBatchScanOptions{Workers: 2}, n1, func(st ColumnarBatchScanStats) {
				if st.DocFallbackParts != 1 || st.DocFallbackRows != n1 {
					t.Fatalf("pre_evol_default expected DocFallbackParts=1 DocFallbackRows=%d, got %+v", n1, st)
				}
			})

			// 2. ZonePredicate referencing missing evolved column MUST NOT prune pre-evolution part!
			verifyScan(col, "pre_evol_zone_on_missing_col", ColumnarBatchScanOptions{
				Workers: 2,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "op_name", Op: ColumnZoneOpEq, IsString: true, StrVal: "chat"},
					{Column: "cost_source", Op: ColumnZoneOpEq, IsString: true, StrVal: "cache"},
					{Column: "latency_ms", Op: ColumnZoneOpGte, IntVal: 60},
				},
			}, n1, func(st ColumnarBatchScanStats) {
				if st.PartsPruned != 0 {
					t.Fatalf("ZonePredicate on missing evolved column falsely pruned pre-evolution part: %+v", st)
				}
			})

			// 3. ZonePredicate on pre-evolution column STILL prunes pre-evolution part.
			prunedStats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name"}, ColumnarBatchScanOptions{
				Workers: 2,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "kind", Op: ColumnZoneOpEq, IsString: true, StrVal: "nonexistent_kind"},
				},
			}, func(_ int, _ *ProjectedColumnBatch) error {
				t.Fatalf("expected part to be pruned by pre-evolution column ZonePredicate")
				return nil
			})
			if err != nil {
				t.Fatalf("pruned scan err: %v", err)
			}
			if prunedStats.PartsPruned != 1 || prunedStats.DocFallbackParts != 0 {
				t.Fatalf("expected PartsPruned=1 DocFallbackParts=0, got %+v", prunedStats)
			}

			// 4. Querying ONLY pre-evolution columns takes 0-doc-fetch fast path even on G1!
			preOnlyStats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "kind"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, _ *ProjectedColumnBatch) error {
				return nil
			})
			if err != nil {
				t.Fatalf("pre-only columns scan err: %v", err)
			}
			if preOnlyStats.DocFallbackParts != 0 || preOnlyStats.DocFallbackRows != 0 {
				t.Fatalf("expected 0 doc fallbacks for pre-evolution columns only, got %+v", preOnlyStats)
			}

			// 5. Fast-path options (ZeroCopyGranules, SkipStringDictMaterialization, AcceptDictCodesU32, PopulateDictHashes) + PreFilter parity.
			verifyScan(col, "pre_evol_zerocopy_u32_hashes", ColumnarBatchScanOptions{
				Workers:                       2,
				ZeroCopyGranules:              true,
				SkipStringDictMaterialization: true,
				AcceptDictCodesU32:            true,
				PopulateDictHashes:            true,
			}, n1, nil)
			verifyScan(col, "pre_evol_prefilter", ColumnarBatchScanOptions{
				Workers:          2,
				PreFilterColumns: []string{"op_name", "kind"},
				PreFilter: func(_ int, batch *ProjectedColumnBatch, _ []bool) (bool, error) {
					return batch.Rows > 0, nil
				},
			}, n1, nil)

			// 6. Insert post-evolution part G2 -> mixed generation (G1 fallback, G2 native 0-doc-fetch!).
			const n2 = 25
			ids2 := make([][]byte, n2)
			docs2 := make([][]byte, n2)
			for i := 0; i < n2; i++ {
				spec := evolveSidecarDocSpec{
					rowID:       int64(n1 + i + 1),
					tenantID:    "t1",
					kind:        "span",
					timeUS:      int64(20000 + i*10),
					opName:      "search",
					hasOpName:   true,
					costSource:  "api",
					hasCostSrc:  true,
					errorGroup:  "err_new",
					hasErrGroup: i%2 == 1,
					latencyMS:   int64(200 + i),
					hasLatency:  true,
				}
				ids2[i] = []byte(fmt.Sprintf("span-%04d", n1+i+1))
				docs2[i] = evolveSidecarMarshalDoc(t, tc.format, spec)
				wantByRowID[spec.rowID] = spec
			}
			if _, err := col.InsertBatch(ids2, docs2); err != nil {
				t.Fatalf("InsertBatch(post-evolution): %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush(post-evolution): %v", err)
			}
			verifyScan(col, "mixed_gen", ColumnarBatchScanOptions{Workers: 2}, n1+n2, func(st ColumnarBatchScanStats) {
				if st.PartsTotal != 2 || st.PartsScanned != 2 || st.DocFallbackParts != 1 || st.DocFallbackRows != n1 {
					t.Fatalf("mixed_gen expected PartsTotal=2 PartsScanned=2 DocFallbackParts=1 DocFallbackRows=%d, got %+v", n1, st)
				}
			})

			// 7. Reopen DB and verify mixed-generation parity persists across reopen.
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			currentDB = nil
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			reopened, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			currentDB = reopened
			col, err = NewCollectionManager(reopened).OpenCollection("spans")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			verifyScan(col, "mixed_gen_reopen", ColumnarBatchScanOptions{Workers: 2}, n1+n2, func(st ColumnarBatchScanStats) {
				if st.DocFallbackParts != 1 || st.DocFallbackRows != n1 {
					t.Fatalf("mixed_gen_reopen expected DocFallbackParts=1 DocFallbackRows=%d, got %+v", n1, st)
				}
			})

			// 8. Compact parts -> newly compacted part serves ALL evolved columns natively with 0 doc fetches!
			cStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{Force: true})
			if err != nil {
				t.Fatalf("ColumnStoreCompact: %v", err)
			}
			if !cStats.Compacted {
				t.Fatalf("expected ColumnStoreCompact to compact mixed-generation parts: %+v", cStats)
			}
			verifyScan(col, "post_compact_zero_doc_fetch", ColumnarBatchScanOptions{Workers: 2}, n1+n2, func(st ColumnarBatchScanStats) {
				if st.DocFallbackParts != 0 || st.DocFallbackRows != 0 {
					t.Fatalf("post_compact expected 0 doc fetches, got %+v", st)
				}
			})
			// And ZonePredicate on evolved column now prunes the compacted part!
			compactPruneStats, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name"}, ColumnarBatchScanOptions{
				Workers: 2,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "op_name", Op: ColumnZoneOpEq, IsString: true, StrVal: "never_written_op"},
				},
			}, func(_ int, _ *ProjectedColumnBatch) error {
				t.Fatalf("expected compacted part to be pruned by evolved column ZonePredicate")
				return nil
			})
			if err != nil {
				t.Fatalf("compactPruneStats err: %v", err)
			}
			if compactPruneStats.PartsPruned == 0 || compactPruneStats.DocFallbackParts != 0 {
				t.Fatalf("expected compacted part pruned with 0 doc fallbacks, got %+v", compactPruneStats)
			}
		})
	}
}

func TestReconcileColumnSidecars_EnforceRLSAndMutations(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_rls",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: evolveSidecarBaseColumns(),
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_rls")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 20
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		tenant := "tenant_a"
		if i%2 == 1 {
			tenant = "tenant_b"
		}
		ids[i] = []byte(fmt.Sprintf("rls-%04d", i))
		docs[i] = evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
			rowID:      int64(i),
			tenantID:   tenant,
			kind:       "span",
			timeUS:     int64(1000 + i),
			opName:     fmt.Sprintf("op_%s_%d", tenant, i),
			hasOpName:  true,
			costSource: "api",
			hasCostSrc: true,
		})
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Evolve schema to add op_name and cost_source.
	added, err := col.ReconcileColumnSidecars(evolveSidecarAddedColumns())
	if err != nil || added != len(evolveSidecarAddedColumns()) {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v)", added, err)
	}

	// Update one tenant_a doc and delete another tenant_a doc after evolution.
	updatedDoc := evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
		rowID:      2,
		tenantID:   "tenant_a",
		kind:       "span",
		timeUS:     2002,
		opName:     "op_updated",
		hasOpName:  true,
		costSource: "override",
		hasCostSrc: true,
	})
	if found, changed, err := col.Update([]byte("rls-0002"), func(_ []byte) ([]byte, bool, error) {
		return updatedDoc, true, nil
	}); err != nil || !found || !changed {
		t.Fatalf("Update: found=%v changed=%v err=%v", found, changed, err)
	}
	if err := col.Delete([]byte("rls-0000")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush after mutations: %v", err)
	}

	// Enable declarative RLS on tenant_id and scan as tenant_a with EnforceRLS: true.
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxA := WithPrincipal(context.Background(), Principal{TenantID: "tenant_a"})

	var mu sync.Mutex
	gotOps := make(map[int64]string)
	_, err = col.ScanProjectedColumnsParallel(ctxA, []string{"row_id", "tenant_id", "op_name", "cost_source"}, ColumnarBatchScanOptions{
		Workers:    2,
		EnforceRLS: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for r := 0; r < batch.Rows; r++ {
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			tenant, _, _ := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
			if tenant != "tenant_a" {
				return fmt.Errorf("RLS leak: saw tenant=%q for row_id=%d", tenant, batch.Columns[0].Int64s[r])
			}
			op, _, _ := evolveSidecarDecodeStringCell(&batch.Columns[2], r)
			gotOps[batch.Columns[0].Int64s[r]] = op
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(EnforceRLS): %v", err)
	}
	// tenant_a had 10 rows (0,2,4,...,18); row 0 deleted, row 2 updated -> 9 visible rows.
	if len(gotOps) != 9 {
		t.Fatalf("got %d visible tenant_a rows, want 9: %+v", len(gotOps), gotOps)
	}
	if _, deletedPresent := gotOps[0]; deletedPresent {
		t.Fatalf("deleted row 0 was returned")
	}
	if gotOps[2] != "op_updated" {
		t.Fatalf("updated row 2 op_name=%q want %q", gotOps[2], "op_updated")
	}
	if gotOps[4] != "op_tenant_a_4" {
		t.Fatalf("pre-evolution row 4 op_name=%q want %q", gotOps[4], "op_tenant_a_4")
	}

	// Also verify RLS policy whose TenantField IS an evolved column (op_name).
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "op_name"})
	ctxOp := WithPrincipal(context.Background(), Principal{TenantID: "op_tenant_a_4"})
	var seenCount int64
	_, err = col.ScanProjectedColumnsParallel(ctxOp, []string{"row_id", "op_name"}, ColumnarBatchScanOptions{
		Workers:    2,
		EnforceRLS: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for r := 0; r < batch.Rows; r++ {
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			op, _, _ := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
			if op != "op_tenant_a_4" {
				return fmt.Errorf("evolved-column RLS leak: saw op=%q", op)
			}
			atomic.AddInt64(&seenCount, 1)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(evolved RLS): %v", err)
	}
	if seenCount != 1 {
		t.Fatalf("evolved-column RLS saw %d rows, want 1", seenCount)
	}
}

func TestReconcileColumnSidecars_ConcurrentReadWriteRace(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_race",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: evolveSidecarBaseColumns(),
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_race")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Seed one initial part so readers have active parts immediately.
	seedIDs := [][]byte{[]byte("seed-0"), []byte("seed-1")}
	seedDocs := [][]byte{
		evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{rowID: 0, tenantID: "t1", kind: "span", timeUS: 100, opName: "seed", hasOpName: true}),
		evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{rowID: 1, tenantID: "t1", kind: "span", timeUS: 101, opName: "seed", hasOpName: true}),
	}
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatalf("seed InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("seed Flush: %v", err)
	}

	var writerWG, readerWG sync.WaitGroup
	errCh := make(chan error, 8)
	done := make(chan struct{})

	// Writer goroutine inserting batches concurrently.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for b := 0; b < 6; b++ {
			ids := make([][]byte, 8)
			docs := make([][]byte, 8)
			for i := 0; i < 8; i++ {
				rid := int64(100 + b*8 + i)
				ids[i] = []byte(fmt.Sprintf("w-%d", rid))
				docs[i] = evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
					rowID:      rid,
					tenantID:   "t1",
					kind:       "span",
					timeUS:     1000 + rid,
					opName:     "chat",
					hasOpName:  true,
					costSource: "api",
					hasCostSrc: true,
				})
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				errCh <- fmt.Errorf("writer InsertBatch: %w", err)
				return
			}
		}
	}()

	// Reconcile goroutine evolving schema concurrently.
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		evolveCols := evolveSidecarAddedColumns()
		for i := range evolveCols {
			if _, err := col.ReconcileColumnSidecars(evolveCols[:i+1]); err != nil {
				errCh <- fmt.Errorf("ReconcileColumnSidecars(%d): %w", i, err)
				return
			}
		}
		// Idempotent repeat.
		if added, err := col.ReconcileColumnSidecars(evolveCols); err != nil || added != 0 {
			errCh <- fmt.Errorf("repeat ReconcileColumnSidecars = (%d, %v)", added, err)
			return
		}
	}()

	// Reader goroutines scanning concurrently while writers & reconcilers run.
	for r := 0; r < 2; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "kind"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, _ *ProjectedColumnBatch) error {
					return nil
				})
				if err != nil {
					errCh <- fmt.Errorf("reader ScanProjectedColumnsParallel: %w", err)
					return
				}
			}
		}()
	}

	writerWG.Wait()
	close(done)
	readerWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Final scan over all evolved columns after concurrency completes.
	var totalRows int64
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name", "cost_source"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
		atomic.AddInt64(&totalRows, int64(batch.Rows))
		return nil
	})
	if err != nil {
		t.Fatalf("final ScanProjectedColumnsParallel: %v", err)
	}
	if totalRows != 50 {
		t.Fatalf("final totalRows=%d want 50", totalRows)
	}
}

func TestReconcileColumnSidecars_CommandWALReplay(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	currentDB := d
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_wal",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: evolveSidecarBaseColumns(),
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_wal")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("w-1"), evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
		rowID:      1,
		tenantID:   "t1",
		kind:       "span",
		timeUS:     1000,
		opName:     "chat",
		hasOpName:  true,
		costSource: "api",
		hasCostSrc: true,
	})); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	addedCols := evolveSidecarAddedColumns()
	if added, err := col.ReconcileColumnSidecars(addedCols); err != nil || added != len(addedCols) {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (%d, nil)", added, err, len(addedCols))
	}
	// Close without explicit Checkpoint so reopen exercises CommandWAL persistence/replay.
	currentDB = nil
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	currentDB = reopened
	reCol, err := NewCollectionManager(reopened).OpenCollection("spans_wal")
	if err != nil {
		t.Fatalf("OpenCollection(reopened): %v", err)
	}
	if got := reCol.StorageLayoutSummary().ColumnCount; got != len(evolveSidecarBaseColumns())+len(addedCols) {
		t.Fatalf("reopened ColumnCount=%d want %d", got, len(evolveSidecarBaseColumns())+len(addedCols))
	}
	var gotOp string
	_, err = reCol.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		if batch.Rows != 1 {
			return fmt.Errorf("rows=%d want 1", batch.Rows)
		}
		gotOp, _, _ = evolveSidecarDecodeStringCell(&batch.Columns[1], 0)
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(reopened): %v", err)
	}
	if gotOp != "chat" {
		t.Fatalf("got op_name=%q want %q", gotOp, "chat")
	}
}

func TestReconcileColumnSidecars_FilterOnlyAlwaysTrueWithMissingEvolvedColumn(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_filter_only_evolve",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: evolveSidecarBaseColumns(),
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_filter_only_evolve")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Pre-evolution part: time_us in [1000, 1009].
	preIDs := make([][]byte, 10)
	preDocs := make([][]byte, 10)
	for i := 0; i < 10; i++ {
		preIDs[i] = []byte(fmt.Sprintf("pre-%02d", i))
		preDocs[i] = evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
			rowID:      int64(i),
			tenantID:   "t1",
			kind:       "span",
			timeUS:     int64(1000 + i),
			opName:     fmt.Sprintf("op_pre_%d", i),
			hasOpName:  true,
			costSource: fmt.Sprintf("cost_pre_%d", i),
			hasCostSrc: true,
		})
	}
	if _, err := col.InsertBatch(preIDs, preDocs); err != nil {
		t.Fatalf("pre InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("pre Flush: %v", err)
	}

	// Evolve schema to add op_name, cost_source, error_group, latency_ms.
	if added, err := col.ReconcileColumnSidecars(evolveSidecarAddedColumns()); err != nil || added != len(evolveSidecarAddedColumns()) {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v)", added, err)
	}

	// Post-evolution part: time_us in [2000, 2009].
	postIDs := make([][]byte, 10)
	postDocs := make([][]byte, 10)
	for i := 0; i < 10; i++ {
		rid := int64(10 + i)
		postIDs[i] = []byte(fmt.Sprintf("post-%02d", i))
		postDocs[i] = evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
			rowID:      rid,
			tenantID:   "t1",
			kind:       "span",
			timeUS:     int64(2000 + i),
			opName:     fmt.Sprintf("op_post_%d", i),
			hasOpName:  true,
			costSource: fmt.Sprintf("cost_post_%d", i),
			hasCostSrc: true,
		})
	}
	if _, err := col.InsertBatch(postIDs, postDocs); err != nil {
		t.Fatalf("post InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("post Flush: %v", err)
	}

	// Always-true filter-only predicate on time_us (time_us >= 500) combined with
	// projected evolved columns (op_name, cost_source). Must skip time_us decode
	// while still materializing evolved columns on the pre-evolution part.
	wantOp := func(rid int64) string {
		if rid < 10 {
			return fmt.Sprintf("op_pre_%d", rid)
		}
		return fmt.Sprintf("op_post_%d", rid-10)
	}
	wantCost := func(rid int64) string {
		if rid < 10 {
			return fmt.Sprintf("cost_pre_%d", rid)
		}
		return fmt.Sprintf("cost_post_%d", rid-10)
	}

	t.Run("standard_scan", func(t *testing.T) {
		var mu sync.Mutex
		gotOps := make(map[int64]string, 20)
		gotCosts := make(map[int64]string, 20)
		st, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"row_id", "time_us", "op_name", "cost_source"},
			ColumnarBatchScanOptions{
				Workers:           2,
				ZonePredicates:    []ColumnZonePredicate{{Column: "time_us", Op: ColumnZoneOpGte, IntVal: 500}},
				FilterOnlyColumns: []bool{false, true, false, false},
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				mu.Lock()
				defer mu.Unlock()
				for r := 0; r < batch.Rows; r++ {
					rid := batch.Columns[0].Int64s[r]
					op, okOp, missOp := evolveSidecarDecodeStringCell(&batch.Columns[2], r)
					if !okOp || missOp {
						return fmt.Errorf("row %d: op_name missing/invalid (ok=%v missing=%v)", rid, okOp, missOp)
					}
					cs, okCS, missCS := evolveSidecarDecodeStringCell(&batch.Columns[3], r)
					if !okCS || missCS {
						return fmt.Errorf("row %d: cost_source missing/invalid (ok=%v missing=%v)", rid, okCS, missCS)
					}
					gotOps[rid] = op
					gotCosts[rid] = cs
				}
				return nil
			},
		)
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		if st.SkippedFilterOnlyColParts < 2 {
			t.Fatalf("SkippedFilterOnlyColParts=%d want >= 2 (stats=%+v)", st.SkippedFilterOnlyColParts, st)
		}
		if st.DocFallbackParts != 1 {
			t.Fatalf("DocFallbackParts=%d want 1 (stats=%+v)", st.DocFallbackParts, st)
		}
		if len(gotOps) != 20 {
			t.Fatalf("got %d rows, want 20", len(gotOps))
		}
		for rid := int64(0); rid < 20; rid++ {
			if gotOps[rid] != wantOp(rid) {
				t.Fatalf("row %d op_name=%q want %q", rid, gotOps[rid], wantOp(rid))
			}
			if gotCosts[rid] != wantCost(rid) {
				t.Fatalf("row %d cost_source=%q want %q", rid, gotCosts[rid], wantCost(rid))
			}
		}
	})

	t.Run("prefilter_and_payload_evolved_columns", func(t *testing.T) {
		var mu sync.Mutex
		gotOps := make(map[int64]string, 20)
		gotCosts := make(map[int64]string, 20)
		st, err := col.ScanProjectedColumnsParallel(
			context.Background(),
			[]string{"row_id", "time_us", "op_name", "cost_source"},
			ColumnarBatchScanOptions{
				Workers:           2,
				ZonePredicates:    []ColumnZonePredicate{{Column: "time_us", Op: ColumnZoneOpGte, IntVal: 500}},
				FilterOnlyColumns: []bool{false, true, false, false},
				PreFilterColumns:  []string{"time_us", "op_name"},
				PreFilter: func(_ int, batch *ProjectedColumnBatch, _ []bool) (bool, error) {
					for r := 0; r < batch.Rows; r++ {
						op, okOp, missOp := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
						if !okOp || missOp || op == "" {
							return false, fmt.Errorf("prefilter row %d: op_name empty/missing (op=%q ok=%v missing=%v)", r, op, okOp, missOp)
						}
					}
					return true, nil
				},
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				mu.Lock()
				defer mu.Unlock()
				for r := 0; r < batch.Rows; r++ {
					rid := batch.Columns[0].Int64s[r]
					op, okOp, missOp := evolveSidecarDecodeStringCell(&batch.Columns[2], r)
					if !okOp || missOp {
						return fmt.Errorf("row %d: op_name missing/invalid", rid)
					}
					cs, okCS, missCS := evolveSidecarDecodeStringCell(&batch.Columns[3], r)
					if !okCS || missCS {
						return fmt.Errorf("row %d: cost_source missing/invalid", rid)
					}
					gotOps[rid] = op
					gotCosts[rid] = cs
				}
				return nil
			},
		)
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel(PreFilter): %v", err)
		}
		if st.SkippedFilterOnlyColParts < 2 {
			t.Fatalf("SkippedFilterOnlyColParts=%d want >= 2 (stats=%+v)", st.SkippedFilterOnlyColParts, st)
		}
		if st.DocFallbackParts != 1 {
			t.Fatalf("DocFallbackParts=%d want 1 (stats=%+v)", st.DocFallbackParts, st)
		}
		if len(gotOps) != 20 {
			t.Fatalf("got %d rows, want 20", len(gotOps))
		}
		for rid := int64(0); rid < 20; rid++ {
			if gotOps[rid] != wantOp(rid) {
				t.Fatalf("row %d op_name=%q want %q", rid, gotOps[rid], wantOp(rid))
			}
			if gotCosts[rid] != wantCost(rid) {
				t.Fatalf("row %d cost_source=%q want %q", rid, gotCosts[rid], wantCost(rid))
			}
		}
	})
}

func TestReconcileColumnSidecars_TypedPredicateAndInt64AggregateParity(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	baseCols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "is_error", Path: "is_error", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
	}
	evolveCols := []ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "latency_ms", Path: "latency_ms", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "is_cached", Path: "is_cached", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
	}

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_typed_readers",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: baseCols,
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_typed_readers")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	marshalDoc := func(i int) []byte {
		kind := "span"
		if i%2 == 1 {
			kind = "event"
		}
		opName := "op_pre"
		if i >= 10 {
			opName = "op_post"
		}
		raw, err := json.Marshal(map[string]any{
			"row_id":     int64(i),
			"kind":       kind,
			"time_us":    int64(1000 + i),
			"is_error":   i%2 == 0,
			"op_name":    opName,
			"latency_ms": int64(10 + i),
			"is_cached":  i%3 == 0,
		})
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return raw
	}

	// Pre-evolution part: rows 0..9.
	preIDs := make([][]byte, 10)
	preDocs := make([][]byte, 10)
	for i := 0; i < 10; i++ {
		preIDs[i] = []byte(fmt.Sprintf("doc-%02d", i))
		preDocs[i] = marshalDoc(i)
	}
	if _, err := col.InsertBatch(preIDs, preDocs); err != nil {
		t.Fatalf("pre InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("pre Flush: %v", err)
	}

	// Evolve schema to append op_name, latency_ms, is_cached.
	if added, err := col.ReconcileColumnSidecars(evolveCols); err != nil || added != len(evolveCols) {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (%d, nil)", added, err, len(evolveCols))
	}

	// Post-evolution part: rows 10..19.
	postIDs := make([][]byte, 10)
	postDocs := make([][]byte, 10)
	for i := 0; i < 10; i++ {
		postIDs[i] = []byte(fmt.Sprintf("doc-%02d", 10+i))
		postDocs[i] = marshalDoc(10 + i)
	}
	if _, err := col.InsertBatch(postIDs, postDocs); err != nil {
		t.Fatalf("post InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("post Flush: %v", err)
	}

	assertExistingColumnReaders := func(t *testing.T, phase string) {
		t.Helper()

		// 1. RunTypedColumnInt64PredicateScan on existing column time_us across pre + post parts.
		scanRes, err := col.RunTypedColumnInt64PredicateScan(TypedColumnInt64PredicateScanRequest{
			Column: "time_us",
			Kind:   TypedColumnInt64PredicateRange,
			Low:    1005,
			High:   1014,
		})
		if err != nil {
			t.Fatalf("%s: RunTypedColumnInt64PredicateScan(time_us): %v", phase, err)
		}
		if len(scanRes.Rows) != 10 {
			t.Fatalf("%s: int64 predicate scan rows=%d want 10", phase, len(scanRes.Rows))
		}
		if scanRes.Diagnostics.DirectTypedColumnAssetReads == 0 {
			t.Fatalf("%s: expected direct typed_column_part reads, got diagnostics=%+v", phase, scanRes.Diagnostics)
		}
		seenDocs := make(map[string]int64, len(scanRes.Rows))
		for _, r := range scanRes.Rows {
			seenDocs[string(r.DocumentID)] = r.Value
		}
		for i := 5; i <= 14; i++ {
			id := fmt.Sprintf("doc-%02d", i)
			if got, ok := seenDocs[id]; !ok || got != int64(1000+i) {
				t.Fatalf("%s: int64 scan doc %q = (%d, %v), want (%d, true)", phase, id, got, ok, 1000+i)
			}
		}

		// 2. RunTypedColumnInt64PredicateAggregate on existing column time_us (Verify + CachedVerify).
		const wantSum = int64(20*1000 + 19*20/2) // 20190
		for _, integrity := range []ColumnAssetReadIntegrity{
			ColumnAssetReadIntegrityVerify,
			ColumnAssetReadIntegrityCachedVerify,
		} {
			aggRes, err := col.RunTypedColumnInt64PredicateAggregate(TypedColumnInt64PredicateAggregateRequest{
				Column:                   "time_us",
				Kind:                     TypedColumnInt64PredicateRange,
				Low:                      1000,
				High:                     1019,
				ColumnAssetReadIntegrity: integrity,
			})
			if err != nil {
				t.Fatalf("%s: RunTypedColumnInt64PredicateAggregate(time_us, %s): %v", phase, integrity, err)
			}
			if aggRes.Count != 20 || aggRes.Sum != wantSum {
				t.Fatalf("%s: int64 aggregate(%s) = (count=%d sum=%d), want (20, %d)", phase, integrity, aggRes.Count, aggRes.Sum, wantSum)
			}
		}

		// 3. RunTypedColumnStringPredicateScan on existing column kind across pre + post parts.
		strRes, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{
			Column: "kind",
			Kind:   TypedColumnStringPredicateEqual,
			Value:  "span",
		})
		if err != nil {
			t.Fatalf("%s: RunTypedColumnStringPredicateScan(kind): %v", phase, err)
		}
		if len(strRes.Rows) != 10 {
			t.Fatalf("%s: string predicate scan rows=%d want 10", phase, len(strRes.Rows))
		}
		for _, r := range strRes.Rows {
			if r.Value != "span" || len(r.DocumentID) == 0 {
				t.Fatalf("%s: unexpected string scan row %+v", phase, r)
			}
		}

		// 4. RunTypedColumnBoolPredicateAggregate on existing column is_error (Verify + CachedVerify).
		for _, integrity := range []ColumnAssetReadIntegrity{
			ColumnAssetReadIntegrityVerify,
			ColumnAssetReadIntegrityCachedVerify,
		} {
			boolRes, err := col.RunTypedColumnBoolPredicateAggregate(TypedColumnBoolPredicateAggregateRequest{
				Column:                   "is_error",
				Kind:                     TypedColumnBoolPredicateEqual,
				Value:                    true,
				ColumnAssetReadIntegrity: integrity,
			})
			if err != nil {
				t.Fatalf("%s: RunTypedColumnBoolPredicateAggregate(is_error, %s): %v", phase, integrity, err)
			}
			if boolRes.TrueCount != 10 {
				t.Fatalf("%s: bool aggregate(%s) TrueCount=%d want 10", phase, integrity, boolRes.TrueCount)
			}
		}

		// 5. RunColumnPhysicalQuery group_count on existing column kind.
		qRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "kind",
		})
		if err != nil {
			t.Fatalf("%s: RunColumnPhysicalQuery(group_count kind): %v", phase, err)
		}
		counts := make(map[string]int, len(qRes.Groups))
		for _, g := range qRes.Groups {
			counts[g.Key] = g.Count
		}
		if counts["span"] != 10 || counts["event"] != 10 {
			t.Fatalf("%s: group_count(kind) = %+v, want span=10 event=10", phase, counts)
		}
	}

	// Phase A: Before compaction — existing columns work across pre+post parts;
	// queries directly targeting missing evolved columns fail closed with ErrColumnQueryPlanUnsupported.
	assertExistingColumnReaders(t, "before_compaction")

	if _, err := col.RunTypedColumnInt64PredicateScan(TypedColumnInt64PredicateScanRequest{
		Column: "latency_ms",
		Kind:   TypedColumnInt64PredicateRange,
		Low:    10,
		High:   29,
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("before_compaction: RunTypedColumnInt64PredicateScan(evolved latency_ms) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	for _, integrity := range []ColumnAssetReadIntegrity{
		ColumnAssetReadIntegrityVerify,
		ColumnAssetReadIntegrityCachedVerify,
	} {
		if _, err := col.RunTypedColumnInt64PredicateAggregate(TypedColumnInt64PredicateAggregateRequest{
			Column:                   "latency_ms",
			Kind:                     TypedColumnInt64PredicateRange,
			Low:                      10,
			High:                     29,
			ColumnAssetReadIntegrity: integrity,
		}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("before_compaction: RunTypedColumnInt64PredicateAggregate(evolved latency_ms, %s) err=%v, want ErrColumnQueryPlanUnsupported", integrity, err)
		}
	}
	if _, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{
		Column: "op_name",
		Kind:   TypedColumnStringPredicateEqual,
		Value:  "op_pre",
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("before_compaction: RunTypedColumnStringPredicateScan(evolved op_name) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	for _, integrity := range []ColumnAssetReadIntegrity{
		ColumnAssetReadIntegrityVerify,
		ColumnAssetReadIntegrityCachedVerify,
	} {
		if _, err := col.RunTypedColumnBoolPredicateAggregate(TypedColumnBoolPredicateAggregateRequest{
			Column:                   "is_cached",
			Kind:                     TypedColumnBoolPredicateEqual,
			Value:                    true,
			ColumnAssetReadIntegrity: integrity,
		}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("before_compaction: RunTypedColumnBoolPredicateAggregate(evolved is_cached, %s) err=%v, want ErrColumnQueryPlanUnsupported", integrity, err)
		}
	}

	// Phase B: Compact parts -> all parts converge to evolved schema; BOTH
	// existing AND evolved columns succeed on every typed reader.
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
	}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}

	assertExistingColumnReaders(t, "after_compaction")

	latScan, err := col.RunTypedColumnInt64PredicateScan(TypedColumnInt64PredicateScanRequest{
		Column: "latency_ms",
		Kind:   TypedColumnInt64PredicateRange,
		Low:    10,
		High:   29,
	})
	if err != nil {
		t.Fatalf("after_compaction: RunTypedColumnInt64PredicateScan(latency_ms): %v", err)
	}
	if len(latScan.Rows) != 20 {
		t.Fatalf("after_compaction: latency_ms scan rows=%d want 20", len(latScan.Rows))
	}

	const wantLatencySum = int64(20*10 + 19*20/2) // 390
	for _, integrity := range []ColumnAssetReadIntegrity{
		ColumnAssetReadIntegrityVerify,
		ColumnAssetReadIntegrityCachedVerify,
	} {
		latAgg, err := col.RunTypedColumnInt64PredicateAggregate(TypedColumnInt64PredicateAggregateRequest{
			Column:                   "latency_ms",
			Kind:                     TypedColumnInt64PredicateRange,
			Low:                      10,
			High:                     29,
			ColumnAssetReadIntegrity: integrity,
		})
		if err != nil {
			t.Fatalf("after_compaction: RunTypedColumnInt64PredicateAggregate(latency_ms, %s): %v", integrity, err)
		}
		if latAgg.Count != 20 || latAgg.Sum != wantLatencySum {
			t.Fatalf("after_compaction: latency_ms aggregate(%s) = (count=%d sum=%d), want (20, %d)", integrity, latAgg.Count, latAgg.Sum, wantLatencySum)
		}
	}

	opScan, err := col.RunTypedColumnStringPredicateScan(TypedColumnStringPredicateScanRequest{
		Column: "op_name",
		Kind:   TypedColumnStringPredicateEqual,
		Value:  "op_pre",
	})
	if err != nil {
		t.Fatalf("after_compaction: RunTypedColumnStringPredicateScan(op_name): %v", err)
	}
	if len(opScan.Rows) != 10 {
		t.Fatalf("after_compaction: op_name scan rows=%d want 10", len(opScan.Rows))
	}

	for _, integrity := range []ColumnAssetReadIntegrity{
		ColumnAssetReadIntegrityVerify,
		ColumnAssetReadIntegrityCachedVerify,
	} {
		cachedAgg, err := col.RunTypedColumnBoolPredicateAggregate(TypedColumnBoolPredicateAggregateRequest{
			Column:                   "is_cached",
			Kind:                     TypedColumnBoolPredicateEqual,
			Value:                    true,
			ColumnAssetReadIntegrity: integrity,
		})
		if err != nil {
			t.Fatalf("after_compaction: RunTypedColumnBoolPredicateAggregate(is_cached, %s): %v", integrity, err)
		}
		// Indices 0, 3, 6, 9, 12, 15, 18 -> 7 rows where i%3 == 0.
		if cachedAgg.TrueCount != 7 {
			t.Fatalf("after_compaction: is_cached aggregate(%s) TrueCount=%d want 7", integrity, cachedAgg.TrueCount)
		}
	}
}

func BenchmarkScanProjectedColumns_CoveredParts(b *testing.B) {
	dir := b.TempDir()
	d := evolveSidecarOpenDB(b, dir)
	b.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	allCols := append(evolveSidecarBaseColumns(), evolveSidecarAddedColumns()...)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_bench",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: allCols,
			},
		},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_bench")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}

	const parts = 4
	const rowsPerPart = 4096
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			rid := int64(p*rowsPerPart + i)
			ids[i] = []byte(fmt.Sprintf("b-%06d", rid))
			docs[i] = evolveSidecarMarshalDoc(b, DocumentFormatJSON, evolveSidecarDocSpec{
				rowID:       rid,
				tenantID:    "t1",
				kind:        "span",
				timeUS:      1_000_000 + rid,
				opName:      "chat",
				hasOpName:   true,
				costSource:  "api",
				hasCostSrc:  true,
				errorGroup:  "none",
				hasErrGroup: true,
				latencyMS:   rid % 500,
				hasLatency:  true,
			})
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch(part=%d): %v", p, err)
		}
		if err := col.Flush(); err != nil {
			b.Fatalf("Flush(part=%d): %v", p, err)
		}
	}

	projCols := []string{"row_id", "kind", "op_name", "cost_source", "latency_ms"}
	opts := ColumnarBatchScanOptions{
		Workers:                       4,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
	}
	// Warm caches.
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), projCols, opts, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err != nil {
		b.Fatalf("warmup scan: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var rows atomic.Int64
		st, err := col.ScanProjectedColumnsParallel(context.Background(), projCols, opts, func(_ int, batch *ProjectedColumnBatch) error {
			rows.Add(int64(batch.Rows))
			return nil
		})
		if err != nil {
			b.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		if rows.Load() != parts*rowsPerPart || st.DocFallbackParts != 0 {
			b.Fatalf("unexpected rows=%d stats=%+v", rows.Load(), st)
		}
	}
}
