package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/typedcolumn"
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

func TestReconcileColumnSidecars_Float32PrecisionAndOverflow(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_f32_parity",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_f32_parity")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{
			[]byte(`{"row_id":1,"score":16777217,"exact_dbl":16777217,"too_big":1e40}`),
			[]byte(`{"row_id":2,"score":1.0000000596046448,"exact_dbl":3.25,"too_big":1.0}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Float32 overflow in existing retained doc is rejected up front.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "too_big", Path: "too_big", ValueType: ColumnStoreValueFloat32, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnDeclaredValueUnsupported) {
		t.Fatalf("ReconcileColumnSidecars(float32 overflow) err=%v, want ErrColumnDeclaredValueUnsupported", err)
	}

	// Reconcile valid float32 + double columns and verify exact parity before & after compaction.
	added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "score", Path: "score", ValueType: ColumnStoreValueFloat32, Owner: TypedStorageOwnerColumnPart},
		{Name: "exact_dbl", Path: "exact_dbl", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
	})
	if err != nil || added != 2 {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (2, nil)", added, err)
	}

	readScores := func(t *testing.T, phase string) (map[int64]float64, map[int64]float64) {
		t.Helper()
		scores := make(map[int64]float64)
		dbls := make(map[int64]float64)
		_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "score", "exact_dbl"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				rid := batch.Columns[0].Int64s[r]
				scores[rid] = batch.Columns[1].Float64s[r]
				dbls[rid] = batch.Columns[2].Float64s[r]
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s: ScanProjectedColumnsParallel: %v", phase, err)
		}
		return scores, dbls
	}

	wantF32 := float64(float32(16777217)) // 16777216
	parsedMid, err := strconv.ParseFloat("1.0000000596046448", 32)
	if err != nil {
		t.Fatalf("ParseFloat midpoint: %v", err)
	}
	wantMidF32 := float32(parsedMid)
	if math.Float32bits(wantMidF32) == math.Float32bits(1.0) {
		t.Fatalf("expected midpoint 1.0000000596046448 to single-round above 1.0")
	}

	preScores, preDbls := readScores(t, "before_compaction")
	if math.Float64bits(preScores[1]) != math.Float64bits(wantF32) {
		t.Fatalf("before_compaction: float32(16777217)=%v want %v", preScores[1], wantF32)
	}
	if math.Float32bits(float32(preScores[2])) != math.Float32bits(wantMidF32) {
		t.Fatalf("before_compaction: float32 midpoint bits=%#x want %#x (double-rounded?)", math.Float32bits(float32(preScores[2])), math.Float32bits(wantMidF32))
	}
	if preDbls[1] != 16777217 {
		t.Fatalf("before_compaction: double(16777217)=%v want 16777217", preDbls[1])
	}

	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	postScores, postDbls := readScores(t, "after_compaction")
	for _, rid := range []int64{1, 2} {
		if math.Float64bits(preScores[rid]) != math.Float64bits(postScores[rid]) {
			t.Fatalf("row %d float32 mismatch before=%v after=%v", rid, preScores[rid], postScores[rid])
		}
		if math.Float64bits(preDbls[rid]) != math.Float64bits(postDbls[rid]) {
			t.Fatalf("row %d double mismatch before=%v after=%v", rid, preDbls[rid], postDbls[rid])
		}
	}
}

func TestReconcileColumnSidecars_IntegerWidthAndSignedness(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_int_bounds",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_int_bounds")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{
			[]byte(`{"row_id":1,"u8":255,"i8":-128,"u16":65535,"i16":-32768,"u32":4294967295,"i32":-2147483648,"bad_u8_hi":256,"bad_u8_neg":-1,"bad_i8":128}`),
			[]byte(`{"row_id":2,"u8":0,"i8":127,"u16":0,"i16":32767,"u32":0,"i32":2147483647,"bad_u8_hi":1,"bad_u8_neg":1,"bad_i8":1}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Out-of-range narrow integers and negative unsigned values rejected up front.
	for _, badCol := range []ColumnStoreColumn{
		{Name: "bad_u8_hi", Path: "bad_u8_hi", ValueType: ColumnStoreValueUint8, Owner: TypedStorageOwnerColumnPart},
		{Name: "bad_u8_neg", Path: "bad_u8_neg", ValueType: ColumnStoreValueUint8, Owner: TypedStorageOwnerColumnPart},
		{Name: "bad_i8", Path: "bad_i8", ValueType: ColumnStoreValueInt8, Owner: TypedStorageOwnerColumnPart},
	} {
		if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{badCol}); !errors.Is(err, ErrColumnDeclaredValueUnsupported) {
			t.Fatalf("ReconcileColumnSidecars(%s) err=%v, want ErrColumnDeclaredValueUnsupported", badCol.Name, err)
		}
	}

	// Valid narrow/unsigned integer columns reconcile and match before & after compaction.
	validCols := []ColumnStoreColumn{
		{Name: "u8", Path: "u8", ValueType: ColumnStoreValueUint8, Owner: TypedStorageOwnerColumnPart},
		{Name: "i8", Path: "i8", ValueType: ColumnStoreValueInt8, Owner: TypedStorageOwnerColumnPart},
		{Name: "u16", Path: "u16", ValueType: ColumnStoreValueUint16, Owner: TypedStorageOwnerColumnPart},
		{Name: "i16", Path: "i16", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "u32", Path: "u32", ValueType: ColumnStoreValueUint32, Owner: TypedStorageOwnerColumnPart},
		{Name: "i32", Path: "i32", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
	}
	if added, err := col.ReconcileColumnSidecars(validCols); err != nil || added != len(validCols) {
		t.Fatalf("ReconcileColumnSidecars(valid ints) = (%d, %v)", added, err)
	}

	readInts := func(t *testing.T, phase string) map[int64][6]int64 {
		t.Helper()
		out := make(map[int64][6]int64)
		_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "u8", "i8", "u16", "i16", "u32", "i32"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				rid := batch.Columns[0].Int64s[r]
				out[rid] = [6]int64{
					batch.Columns[1].Int64s[r],
					batch.Columns[2].Int64s[r],
					batch.Columns[3].Int64s[r],
					batch.Columns[4].Int64s[r],
					batch.Columns[5].Int64s[r],
					batch.Columns[6].Int64s[r],
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s: ScanProjectedColumnsParallel: %v", phase, err)
		}
		return out
	}

	pre := readInts(t, "before_compaction")
	want1 := [6]int64{255, -128, 65535, -32768, 4294967295, -2147483648}
	want2 := [6]int64{0, 127, 0, 32767, 0, 2147483647}
	if pre[1] != want1 || pre[2] != want2 {
		t.Fatalf("before_compaction mismatch: got r1=%v r2=%v", pre[1], pre[2])
	}
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	post := readInts(t, "after_compaction")
	if post[1] != want1 || post[2] != want2 {
		t.Fatalf("after_compaction mismatch: got r1=%v r2=%v", post[1], post[2])
	}
}

func TestReconcileColumnSidecars_CanonicalVectorDimensions(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_vec_dims",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, Owner: TypedStorageOwnerColumnPart},
					{Name: "i8v", Path: "i8v", ValueType: ColumnStoreValueInt8Vector, ElementsPerRow: 8, Owner: TypedStorageOwnerColumnPart},
					{Name: "bits", Path: "bits", ValueType: ColumnStoreValuePackedBitVector, ElementsPerRow: 16, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_vec_dims")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Equivalent dimension aliases must reconcile idempotently (added == 0, err == nil).
	for _, tc := range []struct {
		name string
		col  ColumnStoreColumn
	}{
		{
			name: "float32_vector_elements_per_row_alias",
			col:  ColumnStoreColumn{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, ElementsPerRow: 4, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "float32_vector_both_set_matching",
			col:  ColumnStoreColumn{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, ElementsPerRow: 4, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "packed_bit_vector_explicit_bits",
			col:  ColumnStoreColumn{Name: "bits", Path: "bits", ValueType: ColumnStoreValuePackedBitVector, ElementsPerRow: 16, BitsPerElement: 1, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "packed_bit_vector_omitted_bits",
			col:  ColumnStoreColumn{Name: "bits", Path: "bits", ValueType: ColumnStoreValuePackedBitVector, ElementsPerRow: 16, Owner: TypedStorageOwnerColumnPart},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{tc.col})
			if err != nil || added != 0 {
				t.Fatalf("ReconcileColumnSidecars(%s) = (%d, %v), want (0, nil)", tc.name, added, err)
			}
		})
	}

	// Incompatible vector widths must return ErrColumnSidecarSchemaConflict.
	for _, tc := range []struct {
		name string
		col  ColumnStoreColumn
	}{
		{
			name: "float32_vector_width_mismatch_dims",
			col:  ColumnStoreColumn{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 8, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "float32_vector_width_mismatch_elements",
			col:  ColumnStoreColumn{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, ElementsPerRow: 8, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "int8_vector_width_mismatch",
			col:  ColumnStoreColumn{Name: "i8v", Path: "i8v", ValueType: ColumnStoreValueInt8Vector, ElementsPerRow: 16, Owner: TypedStorageOwnerColumnPart},
		},
		{
			name: "packed_bit_vector_width_mismatch",
			col:  ColumnStoreColumn{Name: "bits", Path: "bits", ValueType: ColumnStoreValuePackedBitVector, ElementsPerRow: 32, Owner: TypedStorageOwnerColumnPart},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{tc.col}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
				t.Fatalf("ReconcileColumnSidecars(%s) err=%v, want ErrColumnSidecarSchemaConflict", tc.name, err)
			}
		})
	}

	// Self-contradictory requested vector metadata must fail validation.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, ElementsPerRow: 8, Owner: TypedStorageOwnerColumnPart},
	}); err == nil {
		t.Fatalf("expected error for contradictory VectorDims=4 vs ElementsPerRow=8")
	}
}

func TestReconcileColumnSidecars_RejectPopulatedRowOnlyToTypedTransition(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)

	// 1. Populated row-only collection rejects adding first typed_column_part column.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "row_only_populated",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerRowAsset},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(populated): %v", err)
	}
	popCol, err := mgr.OpenCollection("row_only_populated")
	if err != nil {
		t.Fatalf("OpenCollection(populated): %v", err)
	}
	if _, err := popCol.Insert([]byte("p1"), []byte(`{"row_id":1,"op_name":"chat"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := popCol.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := popCol.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("ReconcileColumnSidecars(populated row-only -> typed) err=%v, want ErrColumnSidecarSchemaConflict", err)
	}
	// Adding another row-asset-owned column to a populated row-only collection must also be rejected
	// (so forced compaction cannot fail against pre-evolution row-only parts).
	if _, err := popCol.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Owner: TypedStorageOwnerRowAsset},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("ReconcileColumnSidecars(populated row-only -> row-only) err=%v, want ErrColumnSidecarSchemaConflict", err)
	}
	if got := popCol.StorageLayoutSummary().ColumnCount; got != 1 {
		t.Fatalf("rejected transition mutated ColumnCount=%d want 1", got)
	}
	if _, err := popCol.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{Force: true}); err != nil {
		t.Fatalf("ColumnStoreCompact after rejected row-only evolution: %v", err)
	}

	// 2. Empty row-only collection permits adding first typed_column_part column.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "row_only_empty",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerRowAsset},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection(empty): %v", err)
	}
	emptyCol, err := mgr.OpenCollection("row_only_empty")
	if err != nil {
		t.Fatalf("OpenCollection(empty): %v", err)
	}
	if added, err := emptyCol.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); err != nil || added != 1 {
		t.Fatalf("ReconcileColumnSidecars(empty row-only -> typed) = (%d, %v), want (1, nil)", added, err)
	}
	if _, err := emptyCol.Insert([]byte("e1"), []byte(`{"row_id":1,"op_name":"chat"}`)); err != nil {
		t.Fatalf("Insert(emptyCol): %v", err)
	}
	if err := emptyCol.Flush(); err != nil {
		t.Fatalf("Flush(emptyCol): %v", err)
	}
	var gotOp string
	_, err = emptyCol.ScanProjectedColumnsParallel(context.Background(), []string{"op_name"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		gotOp, _, _ = evolveSidecarDecodeStringCell(&batch.Columns[0], 0)
		return nil
	})
	if err != nil || gotOp != "chat" {
		t.Fatalf("ScanProjectedColumnsParallel(emptyCol) gotOp=%q err=%v", gotOp, err)
	}
}

func TestReconcileColumnSidecars_ExistingDocValidationAndCompactGuarantee(t *testing.T) {
	for _, format := range []DocumentFormat{DocumentFormatJSON, DocumentFormatTemplateV1} {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			d := evolveSidecarOpenDB(t, dir)
			t.Cleanup(func() { _ = d.Close() })

			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "spans_doc_validate_" + string(format),
				Options: CollectionOptions{
					DocumentFormat: format,
					PrimaryLayout:  PrimaryLayoutRow,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns: evolveSidecarBaseColumns(),
					},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("spans_doc_validate_" + string(format))
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Row 0 has op_name, Row 1 omits op_name, Row 2 has explicit null cost_source.
			ids := [][]byte{[]byte("v-0"), []byte("v-1"), []byte("v-2")}
			docs := [][]byte{
				evolveSidecarMarshalDoc(t, format, evolveSidecarDocSpec{rowID: 0, tenantID: "t1", kind: "span", timeUS: 100, opName: "chat", hasOpName: true, costSource: "api", hasCostSrc: true}),
				evolveSidecarMarshalDoc(t, format, evolveSidecarDocSpec{rowID: 1, tenantID: "t1", kind: "span", timeUS: 101, hasOpName: false, costSource: "cache", hasCostSrc: true}),
				evolveSidecarMarshalDoc(t, format, evolveSidecarDocSpec{rowID: 2, tenantID: "t1", kind: "span", timeUS: 102, opName: "embed", hasOpName: true, hasCostSrc: true, costSrcNull: true}),
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}

			// Non-nullable addition when an existing doc omits the key MUST fail up front
			// (matching native compaction's ErrColumnDeclaredValueUnsupported rule).
			if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
				{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			}); !errors.Is(err, ErrColumnDeclaredValueUnsupported) {
				t.Fatalf("ReconcileColumnSidecars(non-null absent key) err=%v, want ErrColumnDeclaredValueUnsupported", err)
			}
			// Non-nullable addition when an existing doc has explicit null MUST also fail up front.
			if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
				{Name: "cost_source", Path: "cost_source", ValueType: ColumnStoreValueString, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			}); !errors.Is(err, ErrColumnDeclaredValueUnsupported) {
				t.Fatalf("ReconcileColumnSidecars(non-null explicit null) err=%v, want ErrColumnDeclaredValueUnsupported", err)
			}
			// Schema remains untouched after rejections.
			if got := col.StorageLayoutSummary().ColumnCount; got != len(evolveSidecarBaseColumns()) {
				t.Fatalf("ColumnCount=%d want %d after rejections", got, len(evolveSidecarBaseColumns()))
			}

			// Nullable additions succeed and are guaranteed compactable with exact parity.
			if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
				{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				{Name: "cost_source", Path: "cost_source", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			}); err != nil || added != 2 {
				t.Fatalf("ReconcileColumnSidecars(nullable) = (%d, %v), want (2, nil)", added, err)
			}

			type rowVal struct {
				opVal, opState     string
				costVal, costState string
			}
			cellState := func(ok, missing bool) string {
				if ok {
					return "present"
				}
				if missing {
					return "missing"
				}
				return "null"
			}
			scanAll := func(phase string) map[int64]rowVal {
				out := make(map[int64]rowVal)
				_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name", "cost_source"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
					for r := 0; r < batch.Rows; r++ {
						rid := batch.Columns[0].Int64s[r]
						op, opOK, opMiss := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
						cs, csOK, csMiss := evolveSidecarDecodeStringCell(&batch.Columns[2], r)
						out[rid] = rowVal{
							opVal:     op,
							opState:   cellState(opOK, opMiss),
							costVal:   cs,
							costState: cellState(csOK, csMiss),
						}
					}
					return nil
				})
				if err != nil {
					t.Fatalf("%s: ScanProjectedColumnsParallel: %v", phase, err)
				}
				return out
			}

			pre := scanAll("before_compaction")
			if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
				t.Fatalf("ColumnStoreCompact after accepted ReconcileColumnSidecars: %v", err)
			}
			post := scanAll("after_compaction")
			for _, rid := range []int64{0, 1, 2} {
				if pre[rid] != post[rid] {
					t.Fatalf("row %d parity mismatch before=%+v after=%+v", rid, pre[rid], post[rid])
				}
			}
		})
	}
}

func TestReconcileColumnSidecars_CompactionHeaderScanOverhead(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_compact_scans",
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
	col, err := mgr.OpenCollection("spans_compact_scans")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.Insert([]byte("c-0"), evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
		rowID: 0, tenantID: "t1", kind: "span", timeUS: 100, opName: "chat", hasOpName: true,
	})); err != nil {
		t.Fatalf("Insert(0): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(0): %v", err)
	}

	// 1. Non-evolved collection compaction must perform ZERO pre-evolution header scans.
	columnStoreCompactionPreEvolHeaderScanCount.Store(0)
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{Force: true}); err != nil {
		t.Fatalf("ColumnStoreCompact(non-evolved): %v", err)
	}
	if got := columnStoreCompactionPreEvolHeaderScanCount.Load(); got != 0 {
		t.Fatalf("non-evolved compaction performed %d pre-evolution header scans, want 0", got)
	}

	// 2. Evolve schema on populated collection -> SchemaEvolved=true.
	if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); err != nil || added != 1 {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v)", added, err)
	}
	if !col.currentMeta().Options.ColumnStore.SchemaEvolved {
		t.Fatalf("expected SchemaEvolved=true after evolving populated collection")
	}

	// Insert post-evolution part so compaction has mixed parts.
	if _, err := col.Insert([]byte("c-1"), evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
		rowID: 1, tenantID: "t1", kind: "span", timeUS: 101, opName: "embed", hasOpName: true,
	})); err != nil {
		t.Fatalf("Insert(1): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(1): %v", err)
	}

	// 3. Evolved compaction scans typed-part headers AT MOST ONCE (reusing discovered map in materialization)
	// and clears SchemaEvolved once converged.
	columnStoreCompactionPreEvolHeaderScanCount.Store(0)
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact(evolved): %v", err)
	}
	if got := columnStoreCompactionPreEvolHeaderScanCount.Load(); got != 1 {
		t.Fatalf("evolved compaction performed %d pre-evolution header scans, want 1", got)
	}
	if col.currentMeta().Options.ColumnStore.SchemaEvolved {
		t.Fatalf("expected SchemaEvolved=false after converging compaction")
	}

	// 4. Subsequent compaction after convergence performs ZERO pre-evolution header scans.
	columnStoreCompactionPreEvolHeaderScanCount.Store(0)
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{Force: true}); err != nil {
		t.Fatalf("ColumnStoreCompact(post-converged): %v", err)
	}
	if got := columnStoreCompactionPreEvolHeaderScanCount.Load(); got != 0 {
		t.Fatalf("post-converged compaction performed %d pre-evolution header scans, want 0", got)
	}
}

func TestReconcileColumnSidecars_ReadAtPreFilterDoesNotCorruptPayload(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_readat_prefilter",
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
	col, err := mgr.OpenCollection("spans_readat_prefilter")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Write a pre-evolution part with varied string & numeric values across 32 rows.
	const n = 32
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("ra-%03d", i))
		docs[i] = evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
			rowID:      int64(i),
			tenantID:   fmt.Sprintf("tenant_%02d", i%5),
			kind:       fmt.Sprintf("kind_%02d", i%3),
			timeUS:     int64(10_000 + i*7),
			opName:     fmt.Sprintf("op_%02d", i%4),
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

	if added, err := col.ReconcileColumnSidecars(evolveSidecarAddedColumns()); err != nil || added != len(evolveSidecarAddedColumns()) {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v)", added, err)
	}

	// Force non-mmap ReadAt-backed reads (Windows / remote asset path) while
	// PreFilter materializes the evolved op_name column BEFORE remaining payload
	// columns (tenant_id, kind, time_us) and their dictionaries are decoded from
	// parsed.image.
	columnProjectedScanForceReadAtFallback.Store(true)
	t.Cleanup(func() { columnProjectedScanForceReadAtFallback.Store(false) })

	type gotRow struct {
		tenant string
		kind   string
		timeUS int64
		opName string
	}
	got := make(map[int64]gotRow, n)
	st, err := col.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"row_id", "tenant_id", "kind", "time_us", "op_name"},
		ColumnarBatchScanOptions{
			Workers:          1,
			ReadIntegrity:    ColumnAssetReadIntegrityVerify,
			PreFilterColumns: []string{"op_name"},
			PreFilter: func(_ int, batch *ProjectedColumnBatch, _ []bool) (bool, error) {
				if batch.Rows != n {
					return false, fmt.Errorf("prefilter rows=%d want %d", batch.Rows, n)
				}
				return true, nil
			},
		},
		func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				rid := batch.Columns[0].Int64s[r]
				tenant, okT, _ := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
				kind, okK, _ := evolveSidecarDecodeStringCell(&batch.Columns[2], r)
				op, okO, _ := evolveSidecarDecodeStringCell(&batch.Columns[4], r)
				if !okT || !okK || !okO {
					return fmt.Errorf("row %d missing decoded string (okT=%v okK=%v okO=%v)", rid, okT, okK, okO)
				}
				got[rid] = gotRow{
					tenant: tenant,
					kind:   kind,
					timeUS: batch.Columns[3].Int64s[r],
					opName: op,
				}
			}
			return nil
		},
	)
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(ReadAt PreFilter): %v", err)
	}
	if st.DocFallbackParts != 1 {
		t.Fatalf("DocFallbackParts=%d want 1", st.DocFallbackParts)
	}
	if len(got) != n {
		t.Fatalf("got %d rows want %d", len(got), n)
	}
	for i := 0; i < n; i++ {
		want := gotRow{
			tenant: fmt.Sprintf("tenant_%02d", i%5),
			kind:   fmt.Sprintf("kind_%02d", i%3),
			timeUS: int64(10_000 + i*7),
			opName: fmt.Sprintf("op_%02d", i%4),
		}
		if got[int64(i)] != want {
			t.Fatalf("row %d corrupted under ReadAt PreFilter: got=%+v want=%+v", i, got[int64(i)], want)
		}
	}
}

func TestReconcileColumnSidecars_MixedRowAndTypedDirectRowAssetQuery(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_mixed_row_typed",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_mixed_row_typed")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Pre-evolution part (4 rows).
	if _, err := col.InsertBatch(
		[][]byte{[]byte("m1"), []byte("m2"), []byte("m3"), []byte("m4")},
		[][]byte{
			[]byte(`{"row_id":1,"tag":"alpha","new_tag":"x","op_name":"chat"}`),
			[]byte(`{"row_id":2,"tag":"beta","new_tag":"y","op_name":"chat"}`),
			[]byte(`{"row_id":3,"tag":"alpha","new_tag":"x","op_name":"embed"}`),
			[]byte(`{"row_id":4,"tag":"beta","new_tag":"z","op_name":"embed"}`),
		},
	); err != nil {
		t.Fatalf("pre InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("pre Flush: %v", err)
	}

	// Evolve schema appending both a typed-column field and a new row-asset field.
	added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "new_tag", Path: "new_tag", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
	})
	if err != nil || added != 2 {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (2, nil)", added, err)
	}

	// Post-evolution part (2 rows).
	if _, err := col.InsertBatch(
		[][]byte{[]byte("m5"), []byte("m6")},
		[][]byte{
			[]byte(`{"row_id":5,"tag":"alpha","new_tag":"x","op_name":"chat"}`),
			[]byte(`{"row_id":6,"tag":"gamma","new_tag":"y","op_name":"embed"}`),
		},
	); err != nil {
		t.Fatalf("post InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("post Flush: %v", err)
	}

	assertTagCounts := func(phase string) {
		res, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
			Kind:        ColumnPhysicalQueryGroupCount,
			GroupColumn: "tag",
		})
		if err != nil {
			t.Fatalf("%s: RunColumnPhysicalQuery(tag): %v", phase, err)
		}
		got := make(map[string]int, len(res.Groups))
		for _, g := range res.Groups {
			got[g.Key] = g.Count
		}
		if got["alpha"] != 3 || got["beta"] != 2 || got["gamma"] != 1 {
			t.Fatalf("%s: GroupCount(tag) = %+v, want alpha=3 beta=2 gamma=1", phase, got)
		}
	}

	// Before compaction: unchanged row-owned column works across pre+post parts;
	// missing evolved row-owned column fails closed with ErrColumnQueryPlanUnsupported.
	assertTagCounts("before_compaction")
	if _, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "new_tag",
	}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("before_compaction: RunColumnPhysicalQuery(new_tag) err=%v, want ErrColumnQueryPlanUnsupported", err)
	}

	// After compaction: both unchanged and evolved row-owned columns succeed.
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	assertTagCounts("after_compaction")
	newTagRes, err := col.RunColumnPhysicalQuery(ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "new_tag",
	})
	if err != nil {
		t.Fatalf("after_compaction: RunColumnPhysicalQuery(new_tag): %v", err)
	}
	gotNew := make(map[string]int, len(newTagRes.Groups))
	for _, g := range newTagRes.Groups {
		gotNew[g.Key] = g.Count
	}
	if gotNew["x"] != 3 || gotNew["y"] != 2 || gotNew["z"] != 1 {
		t.Fatalf("after_compaction: GroupCount(new_tag) = %+v, want x=3 y=2 z=1", gotNew)
	}
}

func TestReconcileColumnSidecars_CrossNamePathShadowingRejected(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_cross_shadow",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "alias_col", Path: "real_path", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_cross_shadow")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Exact idempotent redeclaration of aliased column succeeds with added=0.
	if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "alias_col", Path: "real_path", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); err != nil || added != 0 {
		t.Fatalf("idempotent redeclare = (%d, %v), want (0, nil)", added, err)
	}

	// 1. New column Name collides with existing column Path.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "real_path", Path: "other_path", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("Name==existing.Path err=%v, want ErrColumnSidecarSchemaConflict", err)
	}

	// 2. New column Path collides with existing column Name.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "other_name", Path: "alias_col", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("Path==existing.Name err=%v, want ErrColumnSidecarSchemaConflict", err)
	}

	// 3. Cross-collision within the same request batch.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "first_name", Path: "shared_ident", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "shared_ident", Path: "second_path", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("intra-batch cross-collision err=%v, want ErrColumnSidecarSchemaConflict", err)
	}
	if got := col.StorageLayoutSummary().ColumnCount; got != 2 {
		t.Fatalf("ColumnCount=%d want 2 after rejected collisions", got)
	}
}

func TestReconcileColumnSidecars_DuplicateJSONKeysParity(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_dup_json_keys",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_dup_json_keys")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Retained JSON with BOTH duplicate root leaf keys and duplicate parent objects.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("dup-1"), []byte("dup-2")},
		[][]byte{
			[]byte(`{"row_id":1,"dup_leaf":1,"dup_leaf":2,"meta":{"k":"old"},"meta":{"k":"new"}}`),
			[]byte(`{"row_id":2,"dup_leaf":10,"dup_leaf":20,"meta":{"k":"first","k":"second"}}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "dup_leaf", Path: "dup_leaf", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "meta_k", Path: "meta.k", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	})
	if err != nil || added != 2 {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v), want (2, nil)", added, err)
	}

	type dupRow struct {
		leaf int64
		k    string
	}
	scanDup := func(phase string) map[int64]dupRow {
		out := make(map[int64]dupRow, 2)
		_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "dup_leaf", "meta_k"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				rid := batch.Columns[0].Int64s[r]
				k, ok, _ := evolveSidecarDecodeStringCell(&batch.Columns[2], r)
				if !ok {
					return fmt.Errorf("%s: row %d missing meta.k", phase, rid)
				}
				out[rid] = dupRow{leaf: batch.Columns[1].Int64s[r], k: k}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s: ScanProjectedColumnsParallel: %v", phase, err)
		}
		return out
	}

	pre := scanDup("before_compaction")
	want1 := dupRow{leaf: 2, k: "new"}
	want2 := dupRow{leaf: 20, k: "second"}
	if pre[1] != want1 || pre[2] != want2 {
		t.Fatalf("before_compaction: got r1=%+v r2=%+v, want r1=%+v r2=%+v", pre[1], pre[2], want1, want2)
	}

	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{MergeInsertOnlyParts: true}); err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	post := scanDup("after_compaction")
	if post[1] != pre[1] || post[2] != pre[2] {
		t.Fatalf("after_compaction mismatch: pre=%+v post=%+v", pre, post)
	}
}

func TestReconcileColumnSidecars_RejectPopulatedWithAggregateMetadata(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_with_agg_meta",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
				AggregateMetadata: []ColumnAggregateMetadata{
					{Name: "kind_counts", Kind: ColumnAggregateCount, GroupColumn: "kind"},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_with_agg_meta")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2")},
		[][]byte{
			[]byte(`{"row_id":1,"kind":"span","op_name":"chat"}`),
			[]byte(`{"row_id":2,"kind":"event","op_name":"embed"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Verify AggregateMetadataName query succeeds before evolution attempt.
	aggReq := ColumnPhysicalQueryRequest{
		Kind:                  ColumnPhysicalQueryGroupCount,
		GroupColumn:           "kind",
		AggregateMetadataName: "kind_counts",
	}
	if res, err := col.RunColumnPhysicalQuery(aggReq); err != nil || len(res.Groups) != 2 {
		t.Fatalf("pre-reconcile AggregateMetadata query = (groups=%d, err=%v), want (2, nil)", len(res.Groups), err)
	}

	// Online evolution must fail closed on a populated collection with AggregateMetadata.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("ReconcileColumnSidecars(populated with AggregateMetadata) err=%v, want ErrColumnSidecarSchemaConflict", err)
	}
	if got := col.StorageLayoutSummary().ColumnCount; got != 2 {
		t.Fatalf("ColumnCount=%d want 2 after rejection", got)
	}
	// Existing AggregateMetadataName query must remain completely intact.
	if res, err := col.RunColumnPhysicalQuery(aggReq); err != nil || len(res.Groups) != 2 {
		t.Fatalf("post-rejection AggregateMetadata query = (groups=%d, err=%v), want (2, nil)", len(res.Groups), err)
	}
}

func TestReconcileColumnSidecars_RejectPopulatedWithVectorIndex(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	t.Cleanup(func() { _ = d.Close() })

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_with_vec_idx",
		VectorIndexes: []VectorIndexDefinition{
			{
				Name:       "emb_idx",
				Field:      "emb",
				Metric:     VectorMetricCosine,
				Dimensions: 4,
				Strategy:   VectorIndexStrategyColumnGraph,
			},
		},
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnSidecars: &ProjectedColumnSidecarsConfig{
				Columns: []ColumnStoreColumn{
					{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "emb", Path: "emb", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 4, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_with_vec_idx")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	if _, err := col.InsertBatch(
		[][]byte{[]byte("v1"), []byte("v2"), []byte("v3")},
		[][]byte{
			[]byte(`{"row_id":1,"emb":[1,0,0,0],"op_name":"chat"}`),
			[]byte(`{"row_id":2,"emb":[0,1,0,0],"op_name":"embed"}`),
			[]byte(`{"row_id":3,"emb":[0,0,1,0],"op_name":"tool"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, err := col.RebuildVectorIndex("emb_idx"); err != nil {
		t.Fatalf("RebuildVectorIndex: %v", err)
	}

	searchOpts := VectorIndexSearchOptions{
		IndexName: "emb_idx",
		Query:     []float32{1, 0, 0, 0},
		TopK:      2,
	}
	if res, err := col.SearchVectorIndex(searchOpts); err != nil || len(res.Results) == 0 {
		t.Fatalf("pre-reconcile SearchVectorIndex = (n=%d, err=%v), want >0", len(res.Results), err)
	}

	// Online evolution must fail closed on a populated collection with active vector indexes.
	if _, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); !errors.Is(err, ErrColumnSidecarSchemaConflict) {
		t.Fatalf("ReconcileColumnSidecars(populated with vector index) err=%v, want ErrColumnSidecarSchemaConflict", err)
	}
	if got := col.StorageLayoutSummary().ColumnCount; got != 2 {
		t.Fatalf("ColumnCount=%d want 2 after rejection", got)
	}

	// Existing vector index search and rebuild must remain completely intact.
	if res, err := col.SearchVectorIndex(searchOpts); err != nil || len(res.Results) == 0 || string(res.Results[0].ID) != "v1" {
		t.Fatalf("post-rejection SearchVectorIndex = (%+v, %v), want top=v1", res.Results, err)
	}
	if _, err := col.RebuildVectorIndex("emb_idx"); err != nil {
		t.Fatalf("post-rejection RebuildVectorIndex: %v", err)
	}
}

func TestReconcileColumnSidecars_CorruptedSortedRowLocatorFailsClosed(t *testing.T) {
	dir := t.TempDir()
	d := evolveSidecarOpenDB(t, dir)
	currentDB := d
	t.Cleanup(func() {
		if currentDB != nil {
			_ = currentDB.Close()
		}
	})

	sidecarCfg := NewProjectedColumnSidecarConfigForFormat(
		DocumentFormatJSON,
		evolveSidecarBaseColumns(),
		[]ColumnSortKey{{Column: "time_us", Direction: ColumnSortAscending}},
		nil,
	)
	sidecarCfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
	sidecarCfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionNone
	sidecarCfg.CompressionPolicy = TypedColumnCompressionPolicyDefault

	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "spans_corrupt_locator",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutRow,
			ColumnStore:    sidecarCfg,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_corrupt_locator")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 4 rows in non-monotonic time_us order so the sorted part reorders
	// physical rows (primary IDs in sorted order: 1, 3, 0, 2).
	times := []int64{300, 100, 400, 200}
	ids := make([][]byte, len(times))
	docs := make([][]byte, len(times))
	for i, ts := range times {
		ids[i] = []byte(fmt.Sprintf("s-%d", i))
		docs[i] = evolveSidecarMarshalDoc(t, DocumentFormatJSON, evolveSidecarDocSpec{
			rowID:     int64(i),
			tenantID:  "t1",
			kind:      "span",
			timeUS:    ts,
			opName:    fmt.Sprintf("op_%d", i),
			hasOpName: true,
		})
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if added, err := col.ReconcileColumnSidecars([]ColumnStoreColumn{
		{Name: "op_name", Path: "op_name", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}); err != nil || added != 1 {
		t.Fatalf("ReconcileColumnSidecars = (%d, %v)", added, err)
	}

	// Verify baseline scan succeeds before tampering.
	gotBefore := make(map[int64]string, len(times))
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name"}, ColumnarBatchScanOptions{
		Workers:       1,
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for r := 0; r < batch.Rows; r++ {
			op, _, _ := evolveSidecarDecodeStringCell(&batch.Columns[1], r)
			gotBefore[batch.Columns[0].Int64s[r]] = op
		}
		return nil
	}); err != nil {
		t.Fatalf("baseline scan: %v", err)
	}
	for i := 0; i < len(times); i++ {
		if gotBefore[int64(i)] != fmt.Sprintf("op_%d", i) {
			t.Fatalf("baseline row %d op_name=%q want op_%d", i, gotBefore[int64(i)], i)
		}
	}

	// Locate the typed_column_part ref and swap two row-locator entries in the
	// .tca segment on disk while keeping a valid bijection (so ONLY full locator
	// verification against __primary_id catches the swap under SkipChecksums, and
	// section/full checksum verification catches it under CachedVerify).
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithSidecars(columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	if len(view.TypedColumnPartRefs) != 1 {
		closeView()
		t.Fatalf("expected 1 typed part ref, got %d", len(view.TypedColumnPartRefs))
	}
	typedRef := view.TypedColumnPartRefs[0].Ref
	ns, err := columnAssetManagerNamespaceForRoot(view.ColumnAssetRootDir, typedRef.Namespace)
	if err != nil {
		closeView()
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	segPath := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(typedRef.FileID))
	closeView()

	segBytes, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	partBytes := segBytes[typedRef.Offset : typedRef.Offset+typedRef.Length]
	img, err := typedcolumn.ParseColumnPartImage(partBytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	var locSec typedcolumn.ColumnPartImageSection
	foundLoc := false
	for _, sec := range img.Sections {
		if sec.Kind == typedcolumn.ColumnPartImageSectionRowLocators {
			locSec = sec
			foundLoc = true
			break
		}
	}
	if !foundLoc {
		t.Fatalf("row locators section not found in typed part image")
	}
	locPayload := partBytes[locSec.Offset : locSec.Offset+locSec.Length]
	switch locSec.Encoding {
	case typedcolumn.EncodingRowLocatorCompact:
		// Compact row locator: 24-byte header + 8-byte primaryID per partRow.
		// Swap row 0 and row 1 primaryIDs (valid bijection, mismatches __primary_id).
		var tmp [8]byte
		copy(tmp[:], locPayload[24:32])
		copy(locPayload[24:32], locPayload[32:40])
		copy(locPayload[32:40], tmp[:])
	case typedcolumn.EncodingRowLocatorRuns:
		// Runs row locator: 32-byte header + 24-byte entries (start 8, count 8, basePrimaryID 8).
		// Non-monotonic time_us produces 1-row runs; swap basePrimaryID of run 0 and run 1.
		var tmp [8]byte
		copy(tmp[:], locPayload[32+16:32+24])
		copy(locPayload[32+16:32+24], locPayload[32+24+16:32+24+24])
		copy(locPayload[32+24+16:32+24+24], tmp[:])
	case 0:
		// Raw row locator: 4-byte count + 32-byte entries (primaryID 8, partID 8, partRow 8, granule 4, rowInGranule 4).
		var tmp [8]byte
		copy(tmp[:], locPayload[4+16:4+24])
		copy(locPayload[4+16:4+24], locPayload[4+32+16:4+32+24])
		copy(locPayload[4+32+16:4+32+24], tmp[:])
	default:
		t.Fatalf("unexpected row locator encoding %s", locSec.Encoding)
	}
	// Overwrite the segment in place (matching corruptColumnAssetPayloadByte)
	// rather than renaming over an open handle, which fails with Access Denied
	// on Windows where Go's os.Open omits FILE_SHARE_DELETE.
	origInfo, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", segPath, err)
	}
	f, err := os.OpenFile(segPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", segPath, err)
	}
	if _, err := f.WriteAt(segBytes, 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt(%s): %v", segPath, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close(%s): %v", segPath, err)
	}
	future := origInfo.ModTime().Add(2 * time.Second)
	if err := os.Chtimes(segPath, future, future); err != nil {
		t.Fatalf("Chtimes(%s): %v", segPath, err)
	}
	globalColumnAssetMmapPool.InvalidateSegment(segPath)
	globalColumnPartHeaderCache.clear()
	if bc := globalColumnBlockCache.Load(); bc != nil {
		bc.InvalidateRoot(dir)
	}

	// 1. CachedVerify (lazy section-scoped path) MUST fail checksum verification on the tampered locator section.
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name"}, ColumnarBatchScanOptions{
		Workers:       1,
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err == nil {
		t.Fatalf("expected CachedVerify scan to fail closed on tampered sorted row-locator section, got nil error")
	}

	// 2. SkipChecksums (bypassing CRC32) MUST STILL fail ValidateRowLocators against __primary_id
	// rather than silently misjoining op_name to the wrong row.
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"row_id", "op_name"}, ColumnarBatchScanOptions{
		Workers:       1,
		ReadIntegrity: ColumnAssetReadIntegritySkipChecksums,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err == nil {
		t.Fatalf("expected SkipChecksums scan to fail closed on swapped sorted row locators, got nil error")
	}
}
