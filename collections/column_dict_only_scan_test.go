package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func openDictOnlyTestCollection(
	tb testing.TB,
	name string,
	cols []ColumnStoreColumn,
	retained ColumnRetainedPayloadPolicy,
	rls *RLSPolicy,
) (string, *CollectionManager, *Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:  DocumentFormatJSON,
		Columns:         cols,
		RetainedPayload: retained,
		ProfileSupport:  ColumnStoreProfileBenchmarkRelaxed,
	})
	if err != nil {
		_ = d.Close()
		_ = cleanup()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		_ = cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		_ = cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}
	rootDir := d.ColumnAssetRootDir()
	return rootDir, mgr, col, func() {
		_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
		if bc := activeColumnBlockCache(); bc != nil {
			bc.InvalidateRoot(rootDir)
		}
		_ = d.Close()
		_ = cleanup()
	}
}

func collectDictPartStrings(part *ColumnStringDictionaryPart) []string {
	out := make([]string, part.DictLen)
	switch {
	case len(part.DictOffsets) > 1:
		for i := 0; i < part.DictLen; i++ {
			out[i] = string(part.DictArena[part.DictOffsets[i]:part.DictOffsets[i+1]])
		}
	case part.DictBytes != nil:
		for i := 0; i < part.DictLen; i++ {
			out[i] = string(part.DictBytes[i])
		}
	default:
		copy(out, part.Dict[:part.DictLen])
	}
	return out
}

func TestScanColumnStringDictionariesParallel_ParityEmptyAndNoEmptyAndCompaction(t *testing.T) {
	ctx := context.Background()

	for _, withEmpty := range []bool{false, true} {
		t.Run(fmt.Sprintf("with_empty_%v", withEmpty), func(t *testing.T) {
			_, _, col, cleanup := openDictOnlyTestCollection(
				t,
				fmt.Sprintf("dict_only_empty_%v", withEmpty),
				[]ColumnStoreColumn{
					{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
					{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
				},
				ColumnRetainedPayloadNonColumn,
				nil,
			)
			defer cleanup()

			const (
				numParts    = 4
				rowsPerPart = 600
			)
			wantGlobal := make(map[string]struct{})
			wantByPart := make([]map[string]struct{}, numParts)
			for p := 0; p < numParts; p++ {
				wantByPart[p] = make(map[string]struct{})
				ids := make([][]byte, rowsPerPart)
				docs := make([][]byte, rowsPerPart)
				for i := 0; i < rowsPerPart; i++ {
					var s string
					if withEmpty && p%2 == 0 && i%11 == 0 {
						s = ""
					} else {
						s = fmt.Sprintf("phrase-%d-%03d", p%2, (p*31+i)%180)
					}
					wantGlobal[s] = struct{}{}
					wantByPart[p][s] = struct{}{}
					ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
					docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"CounterID":%d}`, s, i))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch part %d: %v", p, err)
				}
			}

			verifyScan := func(label string, wantParts int) {
				t.Helper()
				var (
					mu      sync.Mutex
					gotSet  = make(map[string]struct{})
					partCnt int
				)
				stats, err := col.ScanColumnStringDictionariesParallel(ctx, "SearchPhrase", ColumnStringDictScanOptions{
					Workers:                4,
					PopulateDictHashes:     true,
					SkipHashesIfSinglePart: true,
				}, func(_ int, part *ColumnStringDictionaryPart) error {
					if part.PartCount != wantParts {
						return fmt.Errorf("%s: PartCount=%d want %d", label, part.PartCount, wantParts)
					}
					vals := collectDictPartStrings(part)
					if len(vals) != part.DictLen {
						return fmt.Errorf("%s: vals=%d dictLen=%d", label, len(vals), part.DictLen)
					}
					if wantParts == 1 && part.DictHashes != nil {
						return fmt.Errorf("%s: expected nil DictHashes when SkipHashesIfSinglePart=true on single part", label)
					}
					if wantParts > 1 && len(part.DictHashes) == part.DictLen {
						for ci, s := range vals {
							wantH := columnBlockEmptyDictStringXXH3
							if len(s) > 0 {
								wantH = xxh3.HashString(s)
							}
							if part.DictHashes[ci] != wantH {
								return fmt.Errorf("%s: code=%d hash=0x%x want 0x%x", label, ci, part.DictHashes[ci], wantH)
							}
						}
					}
					mu.Lock()
					partCnt++
					for _, s := range vals {
						gotSet[s] = struct{}{}
					}
					mu.Unlock()
					return nil
				})
				if err != nil {
					t.Fatalf("%s: ScanColumnStringDictionariesParallel: %v", label, err)
				}
				if stats.GranulesScanned != 0 {
					t.Fatalf("%s: expected GranulesScanned=0 (zero row-code decode), got %d", label, stats.GranulesScanned)
				}
				if stats.PartsScanned != int64(wantParts) || partCnt != wantParts {
					t.Fatalf("%s: PartsScanned=%d callbacks=%d want %d", label, stats.PartsScanned, partCnt, wantParts)
				}
				if stats.RowsScanned != numParts*rowsPerPart || stats.VisibleRows != numParts*rowsPerPart {
					t.Fatalf("%s: RowsScanned=%d VisibleRows=%d want %d", label, stats.RowsScanned, stats.VisibleRows, numParts*rowsPerPart)
				}
				if len(gotSet) != len(wantGlobal) {
					t.Fatalf("%s: got %d distinct strings, want %d (withEmpty=%v)", label, len(gotSet), len(wantGlobal), withEmpty)
				}
				if !withEmpty {
					if _, hasEmpty := gotSet[""]; hasEmpty {
						t.Fatalf("%s: unexpected synthetic empty string in dictionary!", label)
					}
				}
				for s := range wantGlobal {
					if _, ok := gotSet[s]; !ok {
						t.Fatalf("%s: missing expected string %q", label, s)
					}
				}
			}

			verifyScan("pre_compact_multi_part", numParts)

			// Compact all 4 insert-only parts into 1 part and re-verify exactness
			// (proving compaction merge preserves zero unreferenced dict entries).
			if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{Force: true, MergeInsertOnlyParts: true}); err != nil {
				t.Fatalf("ColumnStoreCompact: %v", err)
			}
			verifyScan("post_compact_single_part", 1)
		})
	}
}

func TestScanColumnStringDictionariesParallel_UnsupportedFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("empty_column_name", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_empty_name", []ColumnStoreColumn{
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		if _, err := col.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(`{"s":"a"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		_, err := col.ScanColumnStringDictionariesParallel(ctx, "", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("empty colName err=%v want ErrColumnQueryPlanUnsupported", err)
		}
	})

	t.Run("nullable_column", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_nullable", []ColumnStoreColumn{
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		if _, err := col.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(`{"s":"a"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		_, err := col.ScanColumnStringDictionariesParallel(ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("nullable column err=%v want ErrColumnQueryPlanUnsupported", err)
		}
	})

	t.Run("non_dict_string_column", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_nondict", []ColumnStoreColumn{
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: false, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		if _, err := col.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(`{"s":"a"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		_, err := col.ScanColumnStringDictionariesParallel(ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("non-dict string err=%v want ErrColumnQueryPlanUnsupported", err)
		}
	})

	t.Run("non_string_column", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_int64", []ColumnStoreColumn{
			{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		if _, err := col.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(`{"n":1}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		_, err := col.ScanColumnStringDictionariesParallel(ctx, "n", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("int64 column err=%v want ErrColumnQueryPlanUnsupported", err)
		}
	})

	t.Run("mutation_parts_rejected_then_compacted_succeeds", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_mutations", []ColumnStoreColumn{
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()
		if _, err := col.InsertBatch([][]byte{[]byte("1"), []byte("2")}, [][]byte{[]byte(`{"s":"alpha"}`), []byte(`{"s":"beta"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Delete([]byte("2")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		_, err := col.ScanColumnStringDictionariesParallel(ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("with delete mutation err=%v want ErrColumnQueryPlanUnsupported", err)
		}
		// After compaction strips deleted rows and resets MutationParts to 0,
		// dict-only scan must succeed and return ONLY live "alpha"!
		if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{Force: true}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		var got []string
		_, err = col.ScanColumnStringDictionariesParallel(ctx, "s", ColumnStringDictScanOptions{}, func(_ int, p *ColumnStringDictionaryPart) error {
			got = append(got, collectDictPartStrings(p)...)
			return nil
		})
		if err != nil {
			t.Fatalf("post-compact dict-only scan: %v", err)
		}
		sort.Strings(got)
		if len(got) != 1 || got[0] != "alpha" {
			t.Fatalf("post-compact dict strings=%v want [alpha]", got)
		}
	})

	t.Run("rls_enforced_rejected_bypass_allowed", func(t *testing.T) {
		rls := &RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
		}
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_rls", []ColumnStoreColumn{
			{Name: "tenant", Path: "tenant", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, rls)
		defer cleanup()

		bypassCtx := WithPrincipal(ctx, Principal{AllowBypass: true})
		if _, err := col.InsertBatch([][]byte{[]byte("1"), []byte("2")}, [][]byte{
			[]byte(`{"tenant":"t1","s":"a"}`),
			[]byte(`{"tenant":"t2","s":"b"}`),
		}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		col.SetRLSPolicy(*rls)

		// Tenant-scoped context MUST fail closed with ErrColumnQueryPlanUnsupported.
		t1Ctx := WithPrincipal(ctx, Principal{TenantID: "t1"})
		_, err := col.ScanColumnStringDictionariesParallel(t1Ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("RLS tenant context err=%v want ErrColumnQueryPlanUnsupported", err)
		}

		// Bypass context is allowed and returns both strings.
		var got []string
		_, err = col.ScanColumnStringDictionariesParallel(bypassCtx, "s", ColumnStringDictScanOptions{}, func(_ int, p *ColumnStringDictionaryPart) error {
			got = append(got, collectDictPartStrings(p)...)
			return nil
		})
		if err != nil {
			t.Fatalf("RLS bypass scan: %v", err)
		}
		sort.Strings(got)
		if len(got) != 2 || got[0] != "a" || got[1] != "b" {
			t.Fatalf("RLS bypass strings=%v want [a b]", got)
		}
	})
	t.Run("rls_activated_before_snapshot_rejected_fail_closed", func(t *testing.T) {
		// Direct snapshot-view guard check (mirrors TestRLS_ColumnAggregateMetadataGuard).
		if err := validateColumnStringDictScanSnapshotView(columnPhysicalScanSnapshotView{
			ColumnStoreEnabled: true,
			rlsEnforced:        true,
		}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("rlsEnforced snapshot view err=%v want ErrColumnQueryPlanUnsupported", err)
		}

		// End-to-end concurrent-activation simulation: RLS is disabled at the
		// initial c.RLSEnabled() check, then enabled before snapshot preparation.
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_rls_snapshot_race", []ColumnStoreColumn{
			{Name: "tenant", Path: "tenant", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()

		if _, err := col.InsertBatch([][]byte{[]byte("1"), []byte("2")}, [][]byte{
			[]byte(`{"tenant":"t1","s":"a"}`),
			[]byte(`{"tenant":"t2","s":"b"}`),
		}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		enableRLS := func() {
			col.SetRLSPolicy(RLSPolicy{
				Enabled:     true,
				TenantField: "tenant",
			})
		}
		scanColumnStringDictsBeforeSnapshotHook.Store(&enableRLS)
		defer scanColumnStringDictsBeforeSnapshotHook.Store(nil)

		callbacks := 0
		t1Ctx := WithPrincipal(ctx, Principal{TenantID: "t1"})
		_, err := col.ScanColumnStringDictionariesParallel(t1Ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error {
			callbacks++
			return nil
		})
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("snapshot RLS activation err=%v want ErrColumnQueryPlanUnsupported", err)
		}
		if callbacks != 0 {
			t.Fatalf("expected 0 callbacks when snapshot view has rlsEnforced=true, got %d", callbacks)
		}
	})

	t.Run("manifest_row_count_and_part_id_mismatch_fail_closed", func(t *testing.T) {
		typedRef := columnManifestAssetRefForScan{
			Ref:  ColumnAssetRef{Generation: 3, PartID: 42},
			Rows: 100,
		}
		physical := columnManifestAssetRefForScan{
			Ref:  ColumnAssetRef{Generation: 3, PartID: 42},
			Rows: 100,
		}
		if err := validateColumnStringDictPartManifestMatch(typedRef, physical, 42, 100, 100); err != nil {
			t.Fatalf("matching manifest/image failed: %v", err)
		}
		if err := validateColumnStringDictPartManifestMatch(typedRef, physical, 99, 100, 100); err == nil {
			t.Fatal("expected error for mismatched image PartID")
		}
		if err := validateColumnStringDictPartManifestMatch(typedRef, physical, 42, 100, 0); err == nil {
			t.Fatal("expected error for decoded zero-row image vs non-zero manifest")
		}
		if err := validateColumnStringDictPartManifestMatch(typedRef, physical, 42, 99, 99); err == nil {
			t.Fatal("expected error for image/decoded rows != manifest rows")
		}
		if err := validateColumnStringDictPartManifestMatch(typedRef, physical, 42, 101, 100); err == nil {
			t.Fatal("expected error for image header rows != decoded descriptor rows")
		}
		physicalMismatch := physical
		physicalMismatch.Rows = 101
		if err := validateColumnStringDictPartManifestMatch(typedRef, physicalMismatch, 42, 100, 100); err == nil {
			t.Fatal("expected error for decoded rows != physical rows")
		}
	})

	t.Run("rls_read_filter_not_invoked_for_non_bypass_principal", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_rls_no_readfilter", []ColumnStoreColumn{
			{Name: "tenant", Path: "tenant", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()

		if _, err := col.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(`{"tenant":"t1","s":"a"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		readFilterCalled := false
		col.SetRLSPolicy(RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
			ReadFilter: func(_ Principal) ([]RLSPredicate, bool) {
				readFilterCalled = true
				return nil, false
			},
		})

		// Missing principal still fails closed with ErrRLSMissingPrincipal.
		_, err := col.ScanColumnStringDictionariesParallel(ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("missing principal err=%v want ErrRLSMissingPrincipal", err)
		}

		// Valid non-bypass principal must return ErrColumnQueryPlanUnsupported
		// without invoking ReadFilter (so query layer falls back to RLS scan).
		t1Ctx := WithPrincipal(ctx, Principal{TenantID: "t1"})
		_, err = col.ScanColumnStringDictionariesParallel(t1Ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("non-bypass principal err=%v want ErrColumnQueryPlanUnsupported", err)
		}
		if readFilterCalled {
			t.Fatal("ReadFilter should not be evaluated when rejecting dictionary-only fast path")
		}
	})

	t.Run("empty_manifest_still_validates_column_eligibility", func(t *testing.T) {
		_, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_empty_col_check", []ColumnStoreColumn{
			{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
			{Name: "s_null", Path: "s_null", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		}, ColumnRetainedPayloadNonColumn, nil)
		defer cleanup()

		// Produce an active column manifest with zero surviving asset refs
		// (insert -> delete -> compact).
		if _, err := col.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(`{"s":"a","s_null":"b"}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Delete([]byte("1")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{Force: true}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}

		for _, badCol := range []string{"", "undeclared", "s_null"} {
			_, err := col.ScanColumnStringDictionariesParallel(ctx, badCol, ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
			if !errors.Is(err, ErrColumnQueryPlanUnsupported) {
				t.Fatalf("empty manifest col=%q err=%v want ErrColumnQueryPlanUnsupported", badCol, err)
			}
		}
		stats, err := col.ScanColumnStringDictionariesParallel(ctx, "s", ColumnStringDictScanOptions{}, func(_ int, _ *ColumnStringDictionaryPart) error {
			t.Fatal("unexpected callback on empty manifest")
			return nil
		})
		if err != nil {
			t.Fatalf("empty manifest eligible col err=%v", err)
		}
		if stats.PartsScanned != 0 || stats.RowsScanned != 0 {
			t.Fatalf("empty manifest stats=%+v want zeros", stats)
		}
	})
}

func TestScanColumnStringDictionariesParallel_ZeroRowCodeIOAndCorruptDictFailClosed(t *testing.T) {
	ctx := context.Background()
	rootDir, _, col, cleanup := openDictOnlyTestCollection(t, "dict_only_io_crc", []ColumnStoreColumn{
		{Name: "s_a", Path: "s_a", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "s_b", Path: "s_b", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: TypedStorageOwnerColumnPart},
	}, ColumnRetainedPayloadNonColumn, nil)
	defer cleanup()

	// Use 65,536 rows with high-entropy dictionary code assignments so s_a's
	// compressed row-code section is substantially larger than the 64 KiB Stage-1
	// header prefix and larger than descriptor+dictionary checksum bytes.
	const nRows = 65536
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for r := 0; r < nRows; r++ {
		codeA := ((uint64(r) * 2654435761) >> 8) & 511
		codeB := ((uint64(r) * 11400714819323198485) >> 12) & 2047
		sA := fmt.Sprintf("alpha-key-%04d", codeA)
		sB := fmt.Sprintf("beta-key-%04d-%016x", codeB, codeB*0x9e3779b97f4a7c15)
		raw, err := json.Marshal(map[string]any{"s_a": sA, "s_b": sB})
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		ids[r] = []byte(fmt.Sprintf("r%06d", r))
		docs[r] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	ref := view.TypedColumnPartRefs[0].Ref
	closeView()
	raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(rootDir, ref, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read part: %v", err)
	}
	img, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	sAColSec, okCol := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "s_a")
	if !okCol || sAColSec.Length <= 0 {
		t.Fatalf("expected s_a column data section, got ok=%v len=%d", okCol, sAColSec.Length)
	}

	// 1. Corrupt s_a's ROW-CODE column data section — dict-only scan on a
	//    section-scoped mmap view must NEVER read, checksum, or advise s_a's
	//    row-code bytes, so scanning s_a's dictionary succeeds with exact 512
	//    distinct strings and 0 whole-part checksum bytes!
	if i2MmapPoolPlatformSupportsMmap() {
		corruptColDataRelOff := int64(sAColSec.Offset + sAColSec.Length - 1)
		corruptPartFileByteAt(t, rootDir, ref, corruptColDataRelOff)
		resetAllColdColumnCachesForRoot(rootDir)

		fullBefore := columnAssetFullChecksumBytes.Load()
		secBefore := columnAssetSectionChecksumBytes.Load()
		var (
			mu      sync.Mutex
			advised []columnAssetByteRange
		)
		hook := func(_ []byte, off, length int64) {
			mu.Lock()
			advised = append(advised, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&hook)
		var gotCount int
		stats, scanErr := col.ScanColumnStringDictionariesParallel(ctx, "s_a", ColumnStringDictScanOptions{
			Workers:       1,
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, p *ColumnStringDictionaryPart) error {
			gotCount = p.DictLen
			return nil
		})
		columnAssetMadviseWillNeedHook.Store(nil)
		fullDelta := columnAssetFullChecksumBytes.Load() - fullBefore
		secDelta := columnAssetSectionChecksumBytes.Load() - secBefore

		// Restore s_a's row-code byte immediately so subsequent Verify tests
		// validate only dictionary corruption.
		corruptPartFileByteAt(t, rootDir, ref, corruptColDataRelOff)

		if scanErr != nil {
			t.Fatalf("dict-only scan s_a with corrupt row-code byte failed: %v", scanErr)
		}
		if gotCount != 512 || stats.GranulesScanned != 0 {
			t.Fatalf("gotCount=%d granules=%d want 512, 0", gotCount, stats.GranulesScanned)
		}
		if fullDelta != 0 {
			t.Fatalf("dict-only cold CachedVerify scan triggered whole-part checksum bytes=%d, want 0", fullDelta)
		}
		if secDelta <= 0 || secDelta >= int64(sAColSec.Length) {
			t.Fatalf("dict-only cold CachedVerify section checksum bytes=%d, want in (0, s_a row-code len=%d)", secDelta, sAColSec.Length)
		}
		colDataStart := ref.Offset + int64(sAColSec.Offset)
		colDataEnd := colDataStart + int64(sAColSec.Length)
		for _, ev := range advised {
			overlaps := ev.off < colDataEnd && ev.off+ev.length > colDataStart
			if !overlaps {
				continue
			}
			// Only the bounded Stage-1 header prefix at ref.Offset is exempt.
			if ev.off == ref.Offset && ev.length <= columnLookaheadMetaPrefixBytes {
				continue
			}
			t.Fatalf("dict-only scan unexpectedly advised row-code section [%d:%d] via range [%d:%d]",
				colDataStart, colDataEnd, ev.off, ev.off+ev.length)
		}
	}

	// 2. Corrupt s_b's dictionary section bytes -> dict-only scan of s_b MUST
	//    fail closed with checksum mismatch under both CachedVerify and Verify!
	dictSec, okDict := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
	if !okDict || dictSec.Length <= 0 {
		t.Fatalf("expected dictionaries section, got ok=%v len=%d", okDict, dictSec.Length)
	}
	corruptPartFileByteAt(t, rootDir, ref, int64(dictSec.Offset+dictSec.Length-1))
	resetAllColdColumnCachesForRoot(rootDir)

	for _, integrity := range []ColumnAssetReadIntegrity{ColumnAssetReadIntegrityCachedVerify, ColumnAssetReadIntegrityVerify} {
		_, err = col.ScanColumnStringDictionariesParallel(ctx, "s_b", ColumnStringDictScanOptions{
			Workers:       1,
			ReadIntegrity: integrity,
		}, func(_ int, _ *ColumnStringDictionaryPart) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("integrity=%s corrupt dict s_b err=%v want checksum failure", integrity, err)
		}
	}
}
