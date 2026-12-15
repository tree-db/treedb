package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"

	treedb "treedb.dev"
)

func buildW15WideFetchCollection(tb testing.TB, numParts, rowsPerPart, extraCols int) (*Collection, []ColumnarPartRowRequest, []string, func()) {
	tb.Helper()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	cleanup := func() { _ = cleanupErr() }
	mgr := NewCollectionManager(d)

	cols := []ColumnStoreColumn{
		{Name: "event_ts", Path: "event_ts", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_int", Path: "opt_int", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_flt", Path: "opt_flt", ValueType: ColumnStoreValueDouble, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_bool", Path: "opt_bool", ValueType: ColumnStoreValueBool, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "narrow_i32", Path: "narrow_i32", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
		{Name: "narrow_u16", Path: "narrow_u16", ValueType: ColumnStoreValueUint16, Owner: TypedStorageOwnerColumnPart},
	}
	colNames := make([]string, 0, len(cols)+extraCols)
	for _, c := range cols {
		colNames = append(colNames, c.Name)
	}
	for i := 0; i < extraCols; i++ {
		name := fmt.Sprintf("c_%03d", i)
		colNames = append(colNames, name)
		switch i % 4 {
		case 0:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart})
		case 1:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart})
		case 2:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart})
		default:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart})
		}
	}

	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     ColumnRetainedPayloadNonColumn,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		cleanup()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "w15_wide_fetch", Options: colOpts}); err != nil {
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w15_wide_fetch")
	if err != nil {
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}

	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			row := make(map[string]any, len(cols))
			row["event_ts"] = int64(p*100000 + r)
			row["url"] = fmt.Sprintf("https://example.org/p%02d/item/%05d", p, r%512)
			if r%5 == 0 {
				row["opt_int"] = nil
			} else if r%7 != 0 {
				row["opt_int"] = int64(r * 3)
			}
			if r%6 == 0 {
				row["opt_str"] = nil
			} else if r%11 != 0 {
				row["opt_str"] = fmt.Sprintf("opt_p%02d_%03d", p, r%128)
			}
			if r%4 == 0 {
				row["opt_flt"] = nil
			} else if r%9 != 0 {
				row["opt_flt"] = float64(r) * 0.25
			}
			if r%8 == 0 {
				row["opt_bool"] = nil
			} else if r%13 != 0 {
				row["opt_bool"] = r%2 == 0
			}
			row["flag"] = r%3 == 0
			row["score"] = float64(p*1000+r) * 0.5
			row["narrow_i32"] = int32(r - 500)
			row["narrow_u16"] = uint16(r % 60000)
			for i := 0; i < extraCols; i++ {
				name := fmt.Sprintf("c_%03d", i)
				switch i % 4 {
				case 0:
					row[name] = int64(p*10000 + r*17 + i)
				case 1:
					row[name] = fmt.Sprintf("dict_%02d_%02d_%04d", i, p, r%256)
				case 2:
					row[name] = float64(r+i) * 1.125
				default:
					row[name] = (r+i)%2 == 0
				}
			}
			raw, err := json.Marshal(row)
			if err != nil {
				cleanup()
				tb.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("p%02d_r%05d", p, r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		cleanup()
		tb.Fatalf("prepare view: %v", err)
	}
	reqs := make([]ColumnarPartRowRequest, 0, len(view.TypedColumnPartRefs))
	for i, ref := range view.TypedColumnPartRefs {
		rows := []int{0, rowsPerPart / 2, rowsPerPart - 1}
		if i%2 == 1 {
			// Unsorted + duplicate row indices to test remap path under parallelism.
			rows = []int{rowsPerPart - 1, 1, rowsPerPart / 2, 1}
		}
		reqs = append(reqs, ColumnarPartRowRequest{
			Generation: ref.Ref.Generation,
			PartID:     ref.Ref.PartID,
			Rows:       rows,
		})
	}
	closeView()
	return col, reqs, colNames, cleanup
}

func TestFetchProjectedColumnRows_W15_ParallelAndCacheParity(t *testing.T) {
	col, reqs, colNames, cleanup := buildW15WideFetchCollection(t, 4, 256, 24)
	defer cleanup()

	// Include an empty request in the middle to verify empty-row handling.
	reqsWithEmpty := make([]ColumnarPartRowRequest, 0, len(reqs)+1)
	reqsWithEmpty = append(reqsWithEmpty, reqs[0])
	reqsWithEmpty = append(reqsWithEmpty, ColumnarPartRowRequest{
		Generation: reqs[0].Generation,
		PartID:     reqs[0].PartID,
		Rows:       nil,
	})
	reqsWithEmpty = append(reqsWithEmpty, reqs[1:]...)

	ctx := context.Background()

	// Baseline: serial, uncached Verify mode.
	baseBatches, baseStats, err := col.FetchProjectedColumnRows(ctx, colNames, reqsWithEmpty, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityVerify,
		Workers:       1,
	})
	if err != nil {
		t.Fatalf("baseline FetchProjectedColumnRows: %v", err)
	}
	if baseStats.PartsFetched != int64(len(reqs)) {
		t.Fatalf("baseline PartsFetched=%d want %d", baseStats.PartsFetched, len(reqs))
	}

	// Verify parity across worker counts and cache cold/warm modes.
	cases := []struct {
		name      string
		workers   int
		integrity ColumnAssetReadIntegrity
	}{
		{"serial_cached_cold", 1, ColumnAssetReadIntegrityCachedVerify},
		{"serial_cached_warm", 1, ColumnAssetReadIntegrityCachedVerify},
		{"parallel_4_cached", 4, ColumnAssetReadIntegrityCachedVerify},
		{"parallel_8_cached", 8, ColumnAssetReadIntegrityCachedVerify},
		{"parallel_8_verify", 8, ColumnAssetReadIntegrityVerify},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, stats, err := col.FetchProjectedColumnRows(ctx, colNames, reqsWithEmpty, ColumnarRowFetchOptions{
				ReadIntegrity: tc.integrity,
				Workers:       tc.workers,
			})
			if err != nil {
				t.Fatalf("FetchProjectedColumnRows(%s): %v", tc.name, err)
			}
			if stats.PartsFetched != baseStats.PartsFetched || stats.RowsFetched != baseStats.RowsFetched {
				t.Fatalf("%s stats mismatch: got=%+v want=%+v", tc.name, stats, baseStats)
			}
			if !reflect.DeepEqual(got, baseBatches) {
				t.Fatalf("%s batches mismatch vs serial verify baseline", tc.name)
			}
		})
	}

	// Single-part wide-column request with Workers=8 exercises inner column parallelism.
	singleBase, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs[:1], ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityVerify,
		Workers:       1,
	})
	if err != nil {
		t.Fatalf("singleBase: %v", err)
	}
	singlePar, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs[:1], ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       8,
	})
	if err != nil {
		t.Fatalf("singlePar: %v", err)
	}
	if !reflect.DeepEqual(singlePar, singleBase) {
		t.Fatalf("single-part parallel column fetch mismatch vs baseline")
	}

	// Warm fetch should hit cached dicts with zero additional dictionary section decodes.
	beforeDictDecodes := typedColumnAdapterDictSectionDecodeCalls.Load()
	_, _, err = col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       8,
	})
	if err != nil {
		t.Fatalf("warm fetch: %v", err)
	}
	afterDictDecodes := typedColumnAdapterDictSectionDecodeCalls.Load()
	if afterDictDecodes != beforeDictDecodes {
		t.Fatalf("warm FetchProjectedColumnRows triggered %d dict section decodes (want 0)", afterDictDecodes-beforeDictDecodes)
	}
}

func TestFetchProjectedColumnRows_W15_MemoryLimitAndErrors(t *testing.T) {
	col, reqs, colNames, cleanup := buildW15WideFetchCollection(t, 3, 128, 20)
	defer cleanup()

	ctx := context.Background()

	// Tiny memory limit must return ErrColumnRowFetchMemoryLimitExceeded under parallelism.
	_, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity:  ColumnAssetReadIntegrityCachedVerify,
		MaxMemoryBytes: 64,
		Workers:        8,
	})
	if !errors.Is(err, ErrColumnRowFetchMemoryLimitExceeded) {
		t.Fatalf("expected ErrColumnRowFetchMemoryLimitExceeded, got %v", err)
	}

	// Missing part must return ErrColumnPartNotFound.
	missingReqs := []ColumnarPartRowRequest{{Generation: 999999, PartID: 999999, Rows: []int{0}}}
	_, _, err = col.FetchProjectedColumnRows(ctx, colNames, missingReqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       4,
	})
	if !errors.Is(err, ErrColumnPartNotFound) {
		t.Fatalf("expected ErrColumnPartNotFound, got %v", err)
	}

	// Cancelled context must return context.Canceled.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = col.FetchProjectedColumnRows(cctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       4,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Ensure owned string copies remain valid and match byte-for-byte.
	got, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs[:1], ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       4,
	})
	if err != nil {
		t.Fatalf("fetch owned check: %v", err)
	}
	if len(got) != 1 || len(got[0].Columns) != len(colNames) || len(got[0].Columns[1].Strings) == 0 {
		t.Fatalf("unexpected fetch shape: %+v", got)
	}
	if !bytes.HasPrefix([]byte(got[0].Columns[1].Strings[0]), []byte("https://example.org/")) {
		t.Fatalf("unexpected url value %q", got[0].Columns[1].Strings[0])
	}
}

func BenchmarkFetchProjectedColumnRows_W15_WideSelectStar(b *testing.B) {
	col, reqs, colNames, cleanup := buildW15WideFetchCollection(b, 4, 4096, 95)
	defer cleanup()
	ctx := context.Background()

	// Warm block cache once for warm benchmarks.
	if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
		ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		Workers:       8,
	}); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.Run("Before_SerialUncached", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
				ReadIntegrity: ColumnAssetReadIntegrityVerify,
				Workers:       1,
			}); err != nil {
				b.Fatalf("fetch: %v", err)
			}
		}
	})

	b.Run("After_ParallelCachedWarm", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, err := col.FetchProjectedColumnRows(ctx, colNames, reqs, ColumnarRowFetchOptions{
				ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
				Workers:       8,
			}); err != nil {
				b.Fatalf("fetch: %v", err)
			}
		}
	})
}
