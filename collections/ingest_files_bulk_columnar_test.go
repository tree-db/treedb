package collections

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	backenddb "treedb.dev/engine/db"
)

func openDurableCommandWALBulkTestDB(t testing.TB, dir string) *backenddb.DB {
	t.Helper()
	opts := backenddb.Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 backenddb.DurabilityDurable,
		ResolvedProfile:            backenddb.ProfileCommandWALDurable,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	}
	d, err := backenddb.Open(opts)
	if err != nil {
		t.Fatalf("open durable db %q: %v", dir, err)
	}
	return d
}

func runCrashSubprocess(t *testing.T, mode, dir, tsvPath string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestIngestFiles_BulkColumnarCrashSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"TREEDB_W18A_CRASH_MODE="+mode,
		"TREEDB_W18A_CRASH_DIR="+dir,
		"TREEDB_W18A_CRASH_TSV="+tsvPath,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("crash subprocess mode=%s failed: %v\n%s", mode, err, string(out))
	}
}

func TestIngestFiles_BulkColumnarCrashSubprocessHelper(t *testing.T) {
	mode := os.Getenv("TREEDB_W18A_CRASH_MODE")
	if mode == "" {
		return
	}
	dir := os.Getenv("TREEDB_W18A_CRASH_DIR")
	tsvPath := os.Getenv("TREEDB_W18A_CRASH_TSV")
	d := openDurableCommandWALBulkTestDB(t, dir)
	mgr := NewCollectionManager(d)

	switch mode {
	case "bulk_only":
		cols := bulkTestWideEventColumns()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "events",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					Columns:                 cols,
					SortKey:                 []ColumnSortKey{{Column: "c_str"}, {Column: "c_i64"}},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		walBefore := totalWALBytesInDir(t, dir)
		appendsBefore := commandWALAppendCount(t, d)
		if appendsBefore < 1 {
			t.Fatalf("expected CreateCollection to establish applied Command WAL LSN >= 1, got appendsBefore=%d", appendsBefore)
		}
		res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorStop,
			Workers:      4,
			BatchSize:    600,
			TSVHasHeader: true,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 4500 {
			t.Fatalf("RowsInserted=%d want 4500", res.RowsInserted)
		}
		appendsAfter := commandWALAppendCount(t, d)
		if appendsAfter != appendsBefore {
			t.Fatalf("expected zero Command WAL appends during bulk-only ingest, got before=%d after=%d", appendsBefore, appendsAfter)
		}
		walAfter := totalWALBytesInDir(t, dir)
		if walDelta := walAfter - walBefore; walDelta > 64<<10 {
			t.Fatalf("expected bulk columnar ingest to avoid JSON Command WAL amplification, got walDelta=%d bytes (before=%d after=%d)", walDelta, walBefore, walAfter)
		}
		// Exit immediately WITHOUT calling d.Checkpoint(), mgr.Close(), or d.Close()
		// to simulate an instantaneous process crash right after IngestFiles returns.
		os.Exit(0)

	case "mixed_uncheckpointed_post_wal":
		cols := []ColumnStoreColumn{
			{Name: "grp", Path: "grp", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "val", Path: "val", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "mixed",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					Columns:                 cols,
					SortKey:                 []ColumnSortKey{{Column: "grp"}, {Column: "val"}},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("mixed")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		const preRows = 120
		preIDs := make([][]byte, preRows)
		preDocs := make([][]byte, preRows)
		for i := 0; i < preRows; i++ {
			preIDs[i] = []byte(fmt.Sprintf("pre-%06d", i))
			preDocs[i] = []byte(fmt.Sprintf(`{"grp":"pre_%d","val":%d}`, i%5, i+1))
		}
		if _, err := col.InsertBatch(preIDs, preDocs); err != nil {
			t.Fatalf("InsertBatch(pre): %v", err)
		}
		res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorStop,
			Workers:      4,
			BatchSize:    500,
			TSVColumns:   []string{"grp", "val"},
			TSVHasHeader: false,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 3000 {
			t.Fatalf("RowsInserted=%d want 3000", res.RowsInserted)
		}
		const postRows = 180
		postIDs := make([][]byte, postRows)
		postDocs := make([][]byte, postRows)
		for i := 0; i < postRows; i++ {
			postIDs[i] = []byte(fmt.Sprintf("post-%06d", i))
			postDocs[i] = []byte(fmt.Sprintf(`{"grp":"post_%d","val":%d}`, i%7, 100000+i))
		}
		if _, err := col.InsertBatch(postIDs, postDocs); err != nil {
			t.Fatalf("InsertBatch(post): %v", err)
		}
		// Crash immediately WITHOUT Checkpoint() or Close() so the post-ingest
		// InsertBatch MUST replay from the Command WAL on top of the durable root
		// sealed by IngestFiles.
		os.Exit(0)

	default:
		t.Fatalf("unknown crash mode %q", mode)
	}
}

func bulkTestWideEventColumns() []ColumnStoreColumn {
	return []ColumnStoreColumn{
		{Name: "c_i8", Path: "c_i8", ValueType: ColumnStoreValueInt8, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_i16", Path: "c_i16", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_i32", Path: "c_i32", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_i64", Path: "c_i64", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_u8", Path: "c_u8", ValueType: ColumnStoreValueUint8, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_u16", Path: "c_u16", ValueType: ColumnStoreValueUint16, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_u32", Path: "c_u32", ValueType: ColumnStoreValueUint32, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_u64", Path: "c_u64", ValueType: ColumnStoreValueUint64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_f32", Path: "c_f32", ValueType: ColumnStoreValueFloat32, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_f64", Path: "c_f64", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_bool", Path: "c_bool", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_str", Path: "c_str", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "c_ni64", Path: "c_ni64", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "c_nstr", Path: "c_nstr", ValueType: ColumnStoreValueString, Nullable: true, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		{Name: "c_unbound", Path: "c_unbound", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
}

func commandWALAppendCount(t testing.TB, d *backenddb.DB) int64 {
	t.Helper()
	stats := d.Stats()
	raw, ok := stats["treedb.command_wal.append.count_total"]
	if !ok {
		t.Fatalf("DB.Stats() missing treedb.command_wal.append.count_total")
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse treedb.command_wal.append.count_total=%q: %v", raw, err)
	}
	return v
}

func totalWALBytesInDir(t testing.TB, dbDir string) int64 {
	t.Helper()
	walDir := filepath.Join(dbDir, "wal")
	entries, err := os.ReadDir(walDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0
		}
		t.Fatalf("readdir %q: %v", walDir, err)
	}
	var total int64
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasPrefix(name, "commit-") || strings.HasPrefix(name, "wal-") {
			info, err := e.Info()
			if err == nil {
				total += info.Size()
			}
		}
	}
	return total
}

func bulkTestProjectedStringAt(col ProjectedColumnSlice, row int) string {
	if len(col.Strings) > row {
		return col.Strings[row]
	}
	var code int64
	if len(col.DictCodesU32) > row {
		code = int64(col.DictCodesU32[row])
	} else if len(col.DictCodes) > row {
		code = col.DictCodes[row]
	}
	if len(col.Dict) > int(code) {
		return col.Dict[code]
	}
	if len(col.DictBytes) > int(code) {
		return string(col.DictBytes[code])
	}
	if len(col.DictOffsets) > int(code)+1 {
		return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
	}
	return ""
}

func TestIngestFiles_BulkColumnarDurableCrashReopen(t *testing.T) {
	const numRows = 4500
	tsvCols := []string{"c_i8", "c_i16", "c_i32", "c_i64", "c_u8", "c_u16", "c_u32", "c_u64", "c_f32", "c_f64", "c_bool", "c_str", "c_ni64", "c_nstr"}
	tsvPath := filepath.Join(t.TempDir(), "events.tsv")
	var sb strings.Builder
	sb.WriteString(strings.Join(tsvCols, "\t"))
	sb.WriteByte('\n')

	for r := 0; r < numRows; r++ {
		i8 := int8((r % 200) - 100)
		i16 := int16((r % 20000) - 10000)
		i32 := int32(r*3 - 5000)
		i64 := int64(r)*1000 + 7
		u8 := uint8(r % 251)
		u16 := uint16(r % 60000)
		u32 := uint32(r) * 11
		u64 := uint64(r)*100 + 3
		f32 := float32(r%100) * 0.5
		f64 := float64(r%1000) * 0.25
		bVal := r%3 == 0
		sVal := fmt.Sprintf("tag_%02d", r%17)
		ni64Str := `\N`
		if r%5 != 0 {
			ni64Str = fmt.Sprintf("%d", r*2)
		}
		nstrStr := `\N`
		if r%7 != 0 {
			nstrStr = fmt.Sprintf("opt_%d", r%11)
		}
		fmt.Fprintf(&sb, "%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%.2f\t%.2f\t%t\t%s\t%s\t%s\n",
			i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, bVal, sVal, ni64Str, nstrStr)
	}
	if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	// Subprocess runs IngestFiles on durable CommandWAL DB and exits abruptly
	// without calling Checkpoint() or Close().
	crashDir := t.TempDir()
	runCrashSubprocess(t, "bulk_only", crashDir, tsvPath)

	// Also test clean in-process ingest + Close + reopen.
	cleanDir := t.TempDir()
	d := openDurableCommandWALBulkTestDB(t, cleanDir)
	mgr := NewCollectionManager(d)
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "events",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatJSON,
			PrimaryLayout:                PrimaryLayoutColumnShredded,
			DisableIndexedWriteMemtables: true,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				Columns:                 bulkTestWideEventColumns(),
				SortKey:                 []ColumnSortKey{{Column: "c_str"}, {Column: "c_i64"}},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				TypedColumnCompression:  TypedColumnCompressionMinLZ,
				ProfileSupport:          ColumnStoreProfileDurableOnly,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:       IngestFilesFormatTSV,
		OnError:      IngestFilesOnErrorStop,
		Workers:      4,
		BatchSize:    600,
		TSVHasHeader: true,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != numRows {
		t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	verifyDir := func(label, openDir string) {
		t.Helper()
		rd := openDurableCommandWALBulkTestDB(t, openDir)
		rmgr := NewCollectionManager(rd)
		defer func() {
			_ = rmgr.Close()
			_ = rd.Close()
		}()
		rcol, err := rmgr.OpenCollection("events")
		if err != nil {
			t.Fatalf("%s OpenCollection: %v", label, err)
		}
		cnt, err := rcol.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("%s CountDocuments: %v", label, err)
		}
		if cnt.Count != numRows {
			t.Fatalf("%s CountDocuments=%d want %d", label, cnt.Count, numRows)
		}

		var (
			mu      sync.Mutex
			gotRows int64
			seen    = make([]bool, numRows)
		)
		projCols := []string{
			"c_i8", "c_i16", "c_i32", "c_i64",
			"c_u8", "c_u16", "c_u32", "c_u64",
			"c_f32", "c_f64", "c_bool", "c_str",
			"c_ni64", "c_nstr", "c_unbound",
		}
		_, err = rcol.ScanProjectedColumnsParallel(context.Background(), projCols, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
			mu.Lock()
			defer mu.Unlock()
			gotRows += int64(batch.Rows)
			for row := 0; row < batch.Rows; row++ {
				i64 := batch.Columns[3].Int64s[row]
				if i64 < 7 || (i64-7)%1000 != 0 {
					return fmt.Errorf("%s invalid c_i64=%d", label, i64)
				}
				r := int((i64 - 7) / 1000)
				if r < 0 || r >= numRows {
					return fmt.Errorf("%s out-of-range row index %d from c_i64=%d", label, r, i64)
				}
				if seen[r] {
					return fmt.Errorf("%s duplicate row index %d", label, r)
				}
				seen[r] = true

				wantI8 := int64(int8((r % 200) - 100))
				wantI16 := int64(int16((r % 20000) - 10000))
				wantI32 := int64(int32(r*3 - 5000))
				wantU8 := uint64(uint8(r % 251))
				wantU16 := uint64(uint16(r % 60000))
				wantU32 := uint64(uint32(r) * 11)
				wantU64 := uint64(r)*100 + 3
				wantF32 := float64(float32(r%100) * 0.5)
				wantF64 := float64(r%1000) * 0.25
				wantBool := r%3 == 0
				wantStr := fmt.Sprintf("tag_%02d", r%17)

				if got := batch.Columns[0].Int64s[row]; got != wantI8 {
					return fmt.Errorf("%s row %d c_i8=%d want %d", label, r, got, wantI8)
				}
				if got := batch.Columns[1].Int64s[row]; got != wantI16 {
					return fmt.Errorf("%s row %d c_i16=%d want %d", label, r, got, wantI16)
				}
				if got := batch.Columns[2].Int64s[row]; got != wantI32 {
					return fmt.Errorf("%s row %d c_i32=%d want %d", label, r, got, wantI32)
				}
				if got := uint64(batch.Columns[4].Int64s[row]); got != wantU8 {
					return fmt.Errorf("%s row %d c_u8=%d want %d", label, r, got, wantU8)
				}
				if got := uint64(batch.Columns[5].Int64s[row]); got != wantU16 {
					return fmt.Errorf("%s row %d c_u16=%d want %d", label, r, got, wantU16)
				}
				if got := uint64(batch.Columns[6].Int64s[row]); got != wantU32 {
					return fmt.Errorf("%s row %d c_u32=%d want %d", label, r, got, wantU32)
				}
				if got := uint64(batch.Columns[7].Int64s[row]); got != wantU64 {
					return fmt.Errorf("%s row %d c_u64=%d want %d", label, r, got, wantU64)
				}
				if got := batch.Columns[8].Float64s[row]; math.Abs(got-wantF32) > 1e-5 {
					return fmt.Errorf("%s row %d c_f32=%f want %f", label, r, got, wantF32)
				}
				if got := batch.Columns[9].Float64s[row]; math.Abs(got-wantF64) > 1e-6 {
					return fmt.Errorf("%s row %d c_f64=%f want %f", label, r, got, wantF64)
				}
				if got := batch.Columns[10].Bools[row]; got != wantBool {
					return fmt.Errorf("%s row %d c_bool=%v want %v", label, r, got, wantBool)
				}
				if got := bulkTestProjectedStringAt(batch.Columns[11], row); got != wantStr {
					return fmt.Errorf("%s row %d c_str=%q want %q", label, r, got, wantStr)
				}
				ni64Valid := batch.Columns[12].Valid == nil || batch.Columns[12].Valid[row]
				if r%5 == 0 {
					if ni64Valid {
						return fmt.Errorf("%s row %d c_ni64 expected null", label, r)
					}
				} else {
					if !ni64Valid || batch.Columns[12].Int64s[row] != int64(r*2) {
						return fmt.Errorf("%s row %d c_ni64 valid=%v val=%d want %d", label, r, ni64Valid, batch.Columns[12].Int64s[row], int64(r*2))
					}
				}
				nstrValid := batch.Columns[13].Valid == nil || batch.Columns[13].Valid[row]
				if r%7 == 0 {
					if nstrValid {
						return fmt.Errorf("%s row %d c_nstr expected null", label, r)
					}
				} else {
					wantNStr := fmt.Sprintf("opt_%d", r%11)
					if !nstrValid || bulkTestProjectedStringAt(batch.Columns[13], row) != wantNStr {
						return fmt.Errorf("%s row %d c_nstr valid=%v val=%q want %q", label, r, nstrValid, bulkTestProjectedStringAt(batch.Columns[13], row), wantNStr)
					}
				}
				if batch.Columns[14].Valid == nil || batch.Columns[14].Valid[row] {
					return fmt.Errorf("%s row %d c_unbound expected null/missing", label, r)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s ScanProjectedColumnsParallel: %v", label, err)
		}
		if gotRows != numRows {
			t.Fatalf("%s scanned rows=%d want %d", label, gotRows, numRows)
		}
		for r, ok := range seen {
			if !ok {
				t.Fatalf("%s missing row %d after reopen", label, r)
			}
		}
	}

	verifyDir("abrupt-crash-reopen", crashDir)
	verifyDir("clean-reopen", cleanDir)
}

func TestIngestFiles_BulkColumnarMixedNormalInsertAndCrashReopen(t *testing.T) {
	var wantRows int64
	var wantSum int64

	const preRows = 120
	for i := 0; i < preRows; i++ {
		wantRows++
		wantSum += int64(i + 1)
	}

	const bulkRows = 3000
	tsvPath := filepath.Join(t.TempDir(), "mixed.tsv")
	var sb strings.Builder
	for i := 0; i < bulkRows; i++ {
		v := int64(1000 + i)
		fmt.Fprintf(&sb, "bulk_%d\t%d\n", i%13, v)
		wantRows++
		wantSum += v
	}
	if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	const postRows = 180
	for i := 0; i < postRows; i++ {
		wantRows++
		wantSum += int64(100000 + i)
	}

	crashDir := t.TempDir()
	runCrashSubprocess(t, "mixed_uncheckpointed_post_wal", crashDir, tsvPath)

	// Reopen abrupt-crash directory, verify all 3 phases recovered (including
	// Command WAL replay of postRows on top of IngestFiles's durable root), then
	// run GlobalSortMerge compaction and reopen once more.
	rd := openDurableCommandWALBulkTestDB(t, crashDir)
	rmgr := NewCollectionManager(rd)
	rcol, err := rmgr.OpenCollection("mixed")
	if err != nil {
		_ = rmgr.Close()
		_ = rd.Close()
		t.Fatalf("OpenCollection after crash: %v", err)
	}

	expectedGrpByVal := make(map[int64]string, preRows+bulkRows+postRows)
	for i := 0; i < preRows; i++ {
		expectedGrpByVal[int64(i+1)] = fmt.Sprintf("pre_%d", i%5)
	}
	for i := 0; i < bulkRows; i++ {
		expectedGrpByVal[int64(1000+i)] = fmt.Sprintf("bulk_%d", i%13)
	}
	for i := 0; i < postRows; i++ {
		expectedGrpByVal[int64(100000+i)] = fmt.Sprintf("post_%d", i%7)
	}

	checkSum := func(stage string, c *Collection) {
		t.Helper()
		var mu sync.Mutex
		var gotRows, gotSum int64
		seen := make(map[int64]struct{}, len(expectedGrpByVal))
		_, err := c.ScanProjectedColumnsParallel(context.Background(), []string{"grp", "val"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
			mu.Lock()
			defer mu.Unlock()
			gotRows += int64(batch.Rows)
			for i := 0; i < batch.Rows; i++ {
				v := batch.Columns[1].Int64s[i]
				g := bulkTestProjectedStringAt(batch.Columns[0], i)
				wantGrp, ok := expectedGrpByVal[v]
				if !ok {
					return fmt.Errorf("%s unexpected val=%d grp=%q", stage, v, g)
				}
				if g != wantGrp {
					return fmt.Errorf("%s val=%d grp=%q want %q", stage, v, g, wantGrp)
				}
				if _, dup := seen[v]; dup {
					return fmt.Errorf("%s duplicate val=%d", stage, v)
				}
				seen[v] = struct{}{}
				gotSum += v
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s scan: %v", stage, err)
		}
		if gotRows != wantRows || gotSum != wantSum || len(seen) != len(expectedGrpByVal) {
			t.Fatalf("%s got rows=%d unique=%d sum=%d want rows=%d unique=%d sum=%d", stage, gotRows, len(seen), gotSum, wantRows, len(expectedGrpByVal), wantSum)
		}
	}

	checkSum("after-crash-reopen", rcol)

	compactStats, err := rcol.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
	})
	if err != nil {
		_ = rmgr.Close()
		_ = rd.Close()
		t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
	}
	if !compactStats.Compacted {
		_ = rmgr.Close()
		_ = rd.Close()
		t.Fatalf("expected GlobalSortMerge compaction to run, stats=%+v", compactStats)
	}
	checkSum("after-compact", rcol)

	if err := rd.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	_ = rmgr.Close()
	_ = rd.Close()

	rd2 := openDurableCommandWALBulkTestDB(t, crashDir)
	rmgr2 := NewCollectionManager(rd2)
	defer func() {
		_ = rmgr2.Close()
		_ = rd2.Close()
	}()
	rcol2, err := rmgr2.OpenCollection("mixed")
	if err != nil {
		t.Fatalf("OpenCollection after compact reopen: %v", err)
	}
	checkSum("after-compact-reopen", rcol2)
}

func TestIngestFiles_BulkColumnarErrorHandlingAndEligibility(t *testing.T) {
	t.Run("OnErrorIgnoreRollback", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "err_ignore",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("err_ignore")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		tsvPath := filepath.Join(t.TempDir(), "bad_rows.tsv")
		content := "s\tn\nalpha\t10\nbad_row_orphan_str\tnot_an_int\nbeta\t20\ngamma\t30\n"
		if err := os.WriteFile(tsvPath, []byte(content), 0o644); err != nil {
			t.Fatalf("write tsv: %v", err)
		}
		res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorIgnore,
			Workers:      1,
			TSVHasHeader: true,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 3 || res.RowsSkipped != 1 {
			t.Fatalf("got inserted=%d skipped=%d want 3/1", res.RowsInserted, res.RowsSkipped)
		}
		var sum int64
		var seen []string
		_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"s", "n"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for i := 0; i < batch.Rows; i++ {
				seen = append(seen, bulkTestProjectedStringAt(batch.Columns[0], i))
				sum += batch.Columns[1].Int64s[i]
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		if sum != 60 || len(seen) != 3 {
			t.Fatalf("got sum=%d seen=%v want sum=60 len=3", sum, seen)
		}
	})

	t.Run("DuplicateExplicitIDRejected", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "dup_id",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "_id", Path: "_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("dup_id")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		tsvPath := filepath.Join(t.TempDir(), "dup.tsv")
		content := "_id\tn\nid2\t2\nid1\t1\nid2\t3\n"
		if err := os.WriteFile(tsvPath, []byte(content), 0o644); err != nil {
			t.Fatalf("write tsv: %v", err)
		}
		_, err = col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorStop,
			Workers:      1,
			TSVHasHeader: true,
		})
		if !errors.Is(err, ErrDuplicateDocumentID) {
			t.Fatalf("expected ErrDuplicateDocumentID, got %v", err)
		}
	})

	t.Run("ExtraUndeclaredColumnFallsBackCleanly", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "extra_col",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("extra_col")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		tsvPath := filepath.Join(t.TempDir(), "extra.tsv")
		content := "n\textra\n10\tfoo\n20\tbar\n"
		if err := os.WriteFile(tsvPath, []byte(content), 0o644); err != nil {
			t.Fatalf("write tsv: %v", err)
		}
		res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorStop,
			Workers:      1,
			TSVHasHeader: true,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 2 {
			t.Fatalf("RowsInserted=%d want 2", res.RowsInserted)
		}
	})

	t.Run("OnErrorIgnoreEmptyCompactBucketMultiFile", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "err_multi_file",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("err_multi_file")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		tmp := t.TempDir()
		file1 := filepath.Join(tmp, "01_bad_only.tsv")
		file2 := filepath.Join(tmp, "02_valid_extra.tsv")
		if err := os.WriteFile(file1, []byte("s\tn\nbad_only\tnot_an_int\n"), 0o644); err != nil {
			t.Fatalf("write file1: %v", err)
		}
		if err := os.WriteFile(file2, []byte("s\tn\textra\na\t10\tx\nb\t20\ty\nc\t30\tz\n"), 0o644); err != nil {
			t.Fatalf("write file2: %v", err)
		}
		res, err := col.IngestFiles(context.Background(), []string{file1, file2}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorIgnore,
			Workers:      1,
			TSVHasHeader: true,
		})
		if err != nil {
			t.Fatalf("IngestFiles: %v", err)
		}
		if res.RowsInserted != 3 || res.RowsSkipped != 1 {
			t.Fatalf("got inserted=%d skipped=%d want 3/1", res.RowsInserted, res.RowsSkipped)
		}
		got := make(map[string]int64, 3)
		_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"s", "n"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for i := 0; i < batch.Rows; i++ {
				got[bulkTestProjectedStringAt(batch.Columns[0], i)] = batch.Columns[1].Int64s[i]
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		want := map[string]int64{"a": 10, "b": 20, "c": 30}
		if len(got) != len(want) {
			t.Fatalf("got=%v want=%v", got, want)
		}
		for k, wv := range want {
			if got[k] != wv {
				t.Fatalf("key %q got=%d want=%d (all=%v)", k, got[k], wv, got)
			}
		}
	})

	t.Run("OnErrorIgnoreReusesEmptyCompactBucket", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "reuse_bucket",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("reuse_bucket")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		meta := col.currentMeta()
		plan := buildIngestTSVPlan([]string{"s", "n"}, meta)
		w := &ingestWorkerState{
			col:                  col,
			rowMetaSnapshot:      meta,
			docFormat:            DocumentFormatJSON,
			opts:                 IngestFilesOptions{Format: IngestFilesFormatTSV, OnError: IngestFilesOnErrorIgnore, BatchSize: 64, TargetBatchBytes: defaultIngestFilesTargetBatchBytes},
			canPrebuildColumn:    true,
			canBulkAtomicCommit:  true,
			prebuildInnerWorkers: 1,
			preparedIneligible:   new(atomic.Bool),
		}
		defer w.cleanup()

		badFields := []ingestTSVField{{data: []byte("bad")}, {data: []byte("not_an_int")}}
		if err := w.ensureDocBatchModeWithCompact(context.Background(), true, true, true, true, true, plan.declaredSchemaHash, plan.declaredCfg); err != nil {
			t.Fatalf("ensureDocBatchModeWithCompact #1: %v", err)
		}
		if parseErr, err := w.appendCompactTSVRow(context.Background(), plan, badFields); parseErr == nil || err != nil {
			t.Fatalf("row #1 got parseErr=%v err=%v want parseErr!=nil err==nil", parseErr, err)
		}
		firstBucket := w.batchCompactBucket
		if firstBucket == nil || firstBucket.rows != 0 {
			t.Fatalf("expected empty compact bucket retained after row-0 decode failure, got %v", firstBucket)
		}
		for i := 0; i < 8; i++ {
			if err := w.ensureDocBatchModeWithCompact(context.Background(), true, true, true, true, true, plan.declaredSchemaHash, plan.declaredCfg); err != nil {
				t.Fatalf("ensureDocBatchModeWithCompact #%d: %v", i+2, err)
			}
			if parseErr, err := w.appendCompactTSVRow(context.Background(), plan, badFields); parseErr == nil || err != nil {
				t.Fatalf("row #%d got parseErr=%v err=%v", i+2, parseErr, err)
			}
			if w.batchCompactBucket != firstBucket {
				t.Fatalf("consecutive malformed row #%d reallocated compact bucket", i+2)
			}
		}
		// Switching to non-compact mode must clear the retained empty bucket.
		if err := w.ensureDocBatchMode(context.Background(), true, true, false, false, plan.declaredSchemaHash, plan.declaredCfg); err != nil {
			t.Fatalf("ensureDocBatchMode(non-compact): %v", err)
		}
		if w.batchCompactBucket != nil {
			t.Fatalf("expected empty compact bucket cleared when switching to non-compact mode")
		}
	})
}

func TestIngestFiles_CompactBucketConstrainedBudgetCharging(t *testing.T) {
	dir := t.TempDir()
	d := openDurableCommandWALBulkTestDB(t, dir)
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "tight_budget",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatJSON,
			PrimaryLayout:                PrimaryLayoutColumnShredded,
			DisableIndexedWriteMemtables: true,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				TypedColumnCompression:  TypedColumnCompressionMinLZ,
				ProfileSupport:          ColumnStoreProfileDurableOnly,
				Columns: []ColumnStoreColumn{
					{Name: "id_num", Path: "id_num", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "payload", Path: "payload", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tight_budget")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Build a TSV with normal rows interspersed with large distinct strings
	// (~160 KiB each) exceeding a tight 128 KiB live byte budget, exercising
	// both rollback+flush on tryAcquire failure (b.rows > 1) and blocking
	// acquire on single oversized rows (b.rows == 1).
	const (
		numRows     = 40
		largeStrLen = 160 << 10
		budgetLimit = 128 << 10
	)
	expectedPayload := make([]string, numRows)
	tsvPath := filepath.Join(t.TempDir(), "tight_budget.tsv")
	var sb strings.Builder
	sb.WriteString("id_num\tpayload\n")
	for r := 0; r < numRows; r++ {
		var p string
		if r%7 == 3 || r == 0 {
			prefix := fmt.Sprintf("BIG_%03d_", r)
			p = prefix + strings.Repeat(string(byte('a'+(r%26))), largeStrLen-len(prefix))
		} else {
			p = fmt.Sprintf("small_%03d_%s", r, strings.Repeat("x", 1024))
		}
		expectedPayload[r] = p
		fmt.Fprintf(&sb, "%d\t%s\n", r, p)
	}
	if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	prevOverride := ingestByteBudgetOverride.Swap(budgetLimit)
	defer ingestByteBudgetOverride.Store(prevOverride)
	ingestByteBudgetTestPeakBytes.Store(0)

	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:           IngestFilesFormatTSV,
		OnError:          IngestFilesOnErrorStop,
		Workers:          2,
		BatchSize:        100,
		TargetBatchBytes: 64 << 20, // High target so tight budget triggers rollbacks/flushes
		TSVHasHeader:     true,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != numRows {
		t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
	}
	peak := ingestByteBudgetTestPeakBytes.Load()
	if peak < largeStrLen {
		t.Fatalf("expected oversized compact row to be charged to ingest budget (peak=%d < largeStrLen=%d)", peak, largeStrLen)
	}

	var mu sync.Mutex
	seen := make([]bool, numRows)
	_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"id_num", "payload"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
		mu.Lock()
		defer mu.Unlock()
		for i := 0; i < batch.Rows; i++ {
			r := int(batch.Columns[0].Int64s[i])
			if r < 0 || r >= numRows || seen[r] {
				return fmt.Errorf("bad/dup row %d", r)
			}
			seen[r] = true
			if got := bulkTestProjectedStringAt(batch.Columns[1], i); got != expectedPayload[r] {
				return fmt.Errorf("row %d payload len=%d want len=%d", r, len(got), len(expectedPayload[r]))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	for r, ok := range seen {
		if !ok {
			t.Fatalf("missing row %d", r)
		}
	}
}

type bulkTestMixedOwnerParquetRow struct {
	PartCol int64  `parquet:"part_col"`
	RowCol  string `parquet:"row_col"`
	PartStr string `parquet:"part_str"`
}

func TestIngestFiles_BulkColumnarParquetMixedOwners(t *testing.T) {
	const numRows = 400
	pqPath := filepath.Join(t.TempDir(), "mixed_owners.parquet")
	f, err := os.Create(pqPath)
	if err != nil {
		t.Fatalf("create parquet: %v", err)
	}
	pw := parquet.NewGenericWriter[bulkTestMixedOwnerParquetRow](f)
	for g := 0; g < 2; g++ {
		rows := make([]bulkTestMixedOwnerParquetRow, 0, numRows/2)
		for i := 0; i < numRows/2; i++ {
			r := g*(numRows/2) + i
			rows = append(rows, bulkTestMixedOwnerParquetRow{
				PartCol: int64(r)*10 + 1,
				RowCol:  fmt.Sprintf("row_asset_%04d", r),
				PartStr: fmt.Sprintf("part_tag_%02d", r%13),
			})
		}
		if _, err := pw.Write(rows); err != nil {
			_ = f.Close()
			t.Fatalf("write parquet group %d: %v", g, err)
		}
		if err := pw.Flush(); err != nil {
			_ = f.Close()
			t.Fatalf("flush parquet group %d: %v", g, err)
		}
	}
	if err := pw.Close(); err != nil {
		_ = f.Close()
		t.Fatalf("close parquet writer: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close parquet file: %v", err)
	}

	dir := t.TempDir()
	d := openDurableCommandWALBulkTestDB(t, dir)
	mgr := NewCollectionManager(d)
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "pq_mixed",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatJSON,
			PrimaryLayout:                PrimaryLayoutColumnShredded,
			DisableIndexedWriteMemtables: true,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				TypedColumnCompression:  TypedColumnCompressionMinLZ,
				ProfileSupport:          ColumnStoreProfileDurableOnly,
				Columns: []ColumnStoreColumn{
					{Name: "part_col", Path: "part_col", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "row_col", Path: "row_col", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerRowAsset},
					{Name: "part_str", Path: "part_str", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
				},
			},
		},
	})
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("pq_mixed")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}

	appendsBefore := commandWALAppendCount(t, d)
	res, err := col.IngestFiles(context.Background(), []string{pqPath}, IngestFilesOptions{
		Format:    IngestFilesFormatParquet,
		OnError:   IngestFilesOnErrorStop,
		Workers:   2,
		BatchSize: 150,
	})
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("IngestFiles(parquet mixed owners): %v", err)
	}
	if res.RowsInserted != numRows {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
	}
	appendsAfter := commandWALAppendCount(t, d)
	if appendsAfter != appendsBefore {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("expected zero Command WAL appends on mixed-owner durable Parquet bulk ingest, got before=%d after=%d", appendsBefore, appendsAfter)
	}

	verify := func(stage string, c *Collection) {
		t.Helper()
		var mu sync.Mutex
		seenPart := make([]bool, numRows)
		var partCount int
		_, err := c.ScanProjectedColumnsParallel(context.Background(), []string{"part_col", "part_str"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
			mu.Lock()
			defer mu.Unlock()
			for i := 0; i < batch.Rows; i++ {
				v := batch.Columns[0].Int64s[i]
				if v < 1 || (v-1)%10 != 0 {
					return fmt.Errorf("%s invalid part_col=%d", stage, v)
				}
				r := int((v - 1) / 10)
				if r < 0 || r >= numRows || seenPart[r] {
					return fmt.Errorf("%s bad/dup row %d", stage, r)
				}
				seenPart[r] = true
				partCount++
				if got := bulkTestProjectedStringAt(batch.Columns[1], i); got != fmt.Sprintf("part_tag_%02d", r%13) {
					return fmt.Errorf("%s row %d part_str=%q want part_tag_%02d", stage, r, got, r%13)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s typed-column scan: %v", stage, err)
		}
		if partCount != numRows {
			t.Fatalf("%s partCount=%d want %d", stage, partCount, numRows)
		}

		view, closeView, err := c.prepareColumnPhysicalScanSnapshotView()
		if closeView != nil {
			defer closeView()
		}
		if err != nil {
			t.Fatalf("%s prepareColumnPhysicalScanSnapshotView: %v", stage, err)
		}
		seenRowAsset := make(map[string]struct{}, numRows)
		_, err = c.scanColumnPhysicalRowsInSnapshotView(view, columnPhysicalScanRequest{
			ProjectedColumns:  []string{"row_col"},
			RequireInsertOnly: true,
			Visitor: func(row columnPhysicalScanRowView) error {
				if len(row.Values) != 1 || !row.Values[0].Present || row.Values[0].Null {
					return fmt.Errorf("%s unexpected row_col value %+v", stage, row.Values)
				}
				s := row.Values[0].String
				if s == "" && len(row.Values[0].StringBytes) > 0 {
					s = string(row.Values[0].StringBytes)
				}
				if _, dup := seenRowAsset[s]; dup {
					return fmt.Errorf("%s duplicate row_col=%q", stage, s)
				}
				seenRowAsset[s] = struct{}{}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("%s row-asset physical scan: %v", stage, err)
		}
		if len(seenRowAsset) != numRows {
			t.Fatalf("%s rowAssetCount=%d want %d", stage, len(seenRowAsset), numRows)
		}
		for r := 0; r < numRows; r++ {
			want := fmt.Sprintf("row_asset_%04d", r)
			if _, ok := seenRowAsset[want]; !ok {
				t.Fatalf("%s missing row_col=%q", stage, want)
			}
		}
	}

	verify("before-reopen", col)
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("d.Close: %v", err)
	}

	rd := openDurableCommandWALBulkTestDB(t, dir)
	rmgr := NewCollectionManager(rd)
	defer func() {
		_ = rmgr.Close()
		_ = rd.Close()
	}()
	rcol, err := rmgr.OpenCollection("pq_mixed")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	verify("after-reopen", rcol)
}

func TestIngestFiles_BulkColumnarChangeStreamFallbackAndConcurrency(t *testing.T) {
	t.Run("ActiveWatchDeliversEvents", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "cs_watch",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("cs_watch")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "cs_watch"})
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		defer func() { _ = cs.Close() }()

		const numRows = 50
		tsvPath := filepath.Join(t.TempDir(), "cs.tsv")
		var sb strings.Builder
		sb.WriteString("s\tn\n")
		for i := 0; i < numRows; i++ {
			fmt.Fprintf(&sb, "k_%02d\t%d\n", i, i+1)
		}
		if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
			t.Fatalf("write tsv: %v", err)
		}

		res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorStop,
			Workers:      2,
			BatchSize:    20,
			TSVHasHeader: true,
		})
		if err != nil {
			t.Fatalf("IngestFiles with active Watch: %v", err)
		}
		if res.RowsInserted != numRows {
			t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
		}
		for i := 0; i < numRows; i++ {
			ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
			if ev.OperationType != ChangeOpInsert {
				t.Fatalf("event %d op=%v want insert", i, ev.OperationType)
			}
		}
	})

	t.Run("ConcurrentWatchActivationRace", func(t *testing.T) {
		dir := t.TempDir()
		d := openDurableCommandWALBulkTestDB(t, dir)
		mgr := NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name: "cs_race",
			Options: CollectionOptions{
				DocumentFormat:               DocumentFormatJSON,
				PrimaryLayout:                PrimaryLayoutColumnShredded,
				DisableIndexedWriteMemtables: true,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     true,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					TypedColumnCompression:  TypedColumnCompressionMinLZ,
					ProfileSupport:          ColumnStoreProfileDurableOnly,
					Columns: []ColumnStoreColumn{
						{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
						{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("cs_race")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		const numRows = 1200
		tsvPath := filepath.Join(t.TempDir(), "race.tsv")
		var sb strings.Builder
		sb.WriteString("s\tn\n")
		for i := 0; i < numRows; i++ {
			fmt.Fprintf(&sb, "tag_%02d\t%d\n", i%17, i)
		}
		if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
			t.Fatalf("write tsv: %v", err)
		}

		stopWatch := make(chan struct{})
		watchErrCh := make(chan error, 1)
		go func() {
			for {
				select {
				case <-stopWatch:
					watchErrCh <- nil
					return
				default:
				}
				cs, err := mgr.Watch(context.Background(), WatchOptions{Collection: "cs_race"})
				if err != nil {
					watchErrCh <- err
					return
				}
				time.Sleep(2 * time.Millisecond)
				_ = cs.Close()
			}
		}()

		res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
			Format:       IngestFilesFormatTSV,
			OnError:      IngestFilesOnErrorStop,
			Workers:      4,
			BatchSize:    100,
			TSVHasHeader: true,
		})
		close(stopWatch)
		if wErr := <-watchErrCh; wErr != nil {
			t.Fatalf("concurrent Watch error: %v", wErr)
		}
		if err != nil {
			t.Fatalf("IngestFiles with concurrent Watch: %v", err)
		}
		if res.RowsInserted != numRows {
			t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
		}
		cnt, err := col.CountDocuments(context.Background(), DocumentFilter{}, CountOptions{})
		if err != nil {
			t.Fatalf("CountDocuments: %v", err)
		}
		if cnt.Count != numRows {
			t.Fatalf("CountDocuments=%d want %d", cnt.Count, numRows)
		}
	})
}

func TestIngestFiles_WALDisabledTSVPreservesPrebuiltPath(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("open WAL-disabled db: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "wal_off_tsv",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatJSON,
			PrimaryLayout:                PrimaryLayoutColumnShredded,
			DisableIndexedWriteMemtables: true,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				TypedColumnCompression:  TypedColumnCompressionMinLZ,
				ProfileSupport:          ColumnStoreProfileDurableOnly,
				Columns: []ColumnStoreColumn{
					{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wal_off_tsv")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if col.canBulkAtomicCommitIngestColumnBatch(col.currentMeta()) {
		t.Fatalf("expected canBulkAtomicCommitIngestColumnBatch=false when CommandWAL is disabled")
	}

	const numRows = 600
	tsvPath := filepath.Join(t.TempDir(), "wal_off.tsv")
	var sb strings.Builder
	sb.WriteString("s\tn\n")
	for i := 0; i < numRows; i++ {
		fmt.Fprintf(&sb, "w_%02d\t%d\n", i%11, i*3+1)
	}
	if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	// Verify directly that a WAL-disabled worker selects omitJSON=true without
	// entering compact-bucket staging, and emits a prebuilt non-compact batch
	// with preparedTypedImage + preparedRowAsset intact (no discarded images).
	meta := col.currentMeta()
	commitCh := make(chan ingestCommitBatch, 8)
	var skipped atomic.Int64
	normOpts, err := normalizeIngestFilesOptions(IngestFilesOptions{
		Format:       IngestFilesFormatTSV,
		OnError:      IngestFilesOnErrorStop,
		BatchSize:    200,
		TSVHasHeader: true,
	})
	if err != nil {
		t.Fatalf("normalizeIngestFilesOptions: %v", err)
	}
	w := &ingestWorkerState{
		col:                  col,
		rowMetaSnapshot:      meta,
		tsvColTypes:          map[string]ColumnStoreValueType{"s": ColumnStoreValueString, "n": ColumnStoreValueInt64},
		docFormat:            DocumentFormatJSON,
		opts:                 normOpts,
		canPrebuildColumn:    col.canPrebuildIngestColumnBatch(meta),
		canBulkAtomicCommit:  col.canBulkAtomicCommitIngestColumnBatch(meta),
		prebuildInnerWorkers: 1,
		preparedIneligible:   new(atomic.Bool),
		commitCh:             commitCh,
		rowsSkipped:          &skipped,
	}
	defer w.cleanup()
	plan := buildIngestTSVPlan([]string{"s", "n"}, meta)
	_, useDirectDeclared, allDeclared, omitJSON := w.tsvColumnPrebuildFlags(plan)
	if !useDirectDeclared || !allDeclared || !omitJSON {
		t.Fatalf("expected WAL-disabled TSV to keep zero-JSON declared prebuild: useDirect=%v allDeclared=%v omitJSON=%v", useDirectDeclared, allDeclared, omitJSON)
	}
	if omitJSON && w.canBulkAtomicCommit && plan.canUseCompactBucket {
		t.Fatalf("expected WAL-disabled TSV to avoid compact-bucket fallback path")
	}
	if _, err := w.processFile(context.Background(), tsvPath); err != nil {
		t.Fatalf("worker processFile: %v", err)
	}
	if err := w.flush(context.Background()); err != nil {
		t.Fatalf("worker flush: %v", err)
	}
	close(commitCh)
	var prebuiltBatches int
	var prebuiltRows int
	for batch := range commitCh {
		if batch.kind != ingestBatchPrebuiltColumn || batch.prebuilt == nil {
			t.Fatalf("expected ingestBatchPrebuiltColumn, got kind=%v", batch.kind)
		}
		if batch.prebuilt.compactBucket != nil {
			t.Fatalf("expected WAL-disabled prebuilt batch compactBucket=nil")
		}
		if batch.prebuilt.bulkAtomicCommit {
			t.Fatalf("expected WAL-disabled prebuilt batch bulkAtomicCommit=false")
		}
		if !batch.prebuilt.omittedDocuments || batch.prebuilt.preparedTypedImage == nil || batch.prebuilt.preparedRowAsset == nil {
			t.Fatalf("expected WAL-disabled prebuilt batch to preserve omittedDocuments=true and prepared images")
		}
		prebuiltBatches++
		prebuiltRows += batch.prebuilt.rowCount
		batch.prebuilt.release()
	}
	if prebuiltBatches == 0 || prebuiltRows != numRows {
		t.Fatalf("got prebuiltBatches=%d prebuiltRows=%d want >=1 batches and %d rows", prebuiltBatches, prebuiltRows, numRows)
	}
}

func TestIngestFiles_CompactBucketMemoryBudgetAndLargerL0Parts(t *testing.T) {
	dir := t.TempDir()
	d := openDurableCommandWALBulkTestDB(t, dir)
	mgr := NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	const numCols = 64
	cols := make([]ColumnStoreColumn, 0, numCols)
	colNames := make([]string, 0, numCols)
	for i := 0; i < numCols; i++ {
		name := fmt.Sprintf("c%02d", i)
		vt := ColumnStoreValueInt32
		switch i % 4 {
		case 0:
			vt = ColumnStoreValueInt64
		case 1:
			vt = ColumnStoreValueString
		case 2:
			vt = ColumnStoreValueInt16
		}
		cols = append(cols, ColumnStoreColumn{
			Name:       name,
			Path:       name,
			ValueType:  vt,
			Owner:      TypedStorageOwnerColumnPart,
			Dictionary: vt == ColumnStoreValueString,
		})
		colNames = append(colNames, name)
	}
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "wide64",
		Options: CollectionOptions{
			DocumentFormat:               DocumentFormatJSON,
			PrimaryLayout:                PrimaryLayoutColumnShredded,
			DisableIndexedWriteMemtables: true,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				Columns:                 cols,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				TypedColumnCompression:  TypedColumnCompressionMinLZ,
				ProfileSupport:          ColumnStoreProfileDurableOnly,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide64")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numRows = 4000
	tsvPath := filepath.Join(t.TempDir(), "wide64.tsv")
	var sb strings.Builder
	for r := 0; r < numRows; r++ {
		for c := 0; c < numCols; c++ {
			if c > 0 {
				sb.WriteByte('\t')
			}
			if cols[c].ValueType == ColumnStoreValueString {
				fmt.Fprintf(&sb, "s_%d_%d", c, r%64)
			} else {
				fmt.Fprintf(&sb, "%d", (r+c)%10000)
			}
		}
		sb.WriteByte('\n')
	}
	if err := os.WriteFile(tsvPath, []byte(sb.String()), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	// Under legacy columnDeclaredValue staging (64 * 160 B = 10,240 B/row),
	// 4,000 rows would charge >40 MiB and produce ~21 L0 parts at a 2 MiB target.
	// With compact column-major builders (~300 B/row), all 4,000 rows fit within
	// 2 MiB in a single L0 part.
	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:           IngestFilesFormatTSV,
		OnError:          IngestFilesOnErrorStop,
		Workers:          1,
		BatchSize:        50_000,
		TargetBatchBytes: 2 << 20,
		TSVColumns:       colNames,
		TSVHasHeader:     false,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != numRows {
		t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
	}
	peak := ingestByteBudgetTestPeakBytes.Load()
	parts, err := col.InspectTypedColumnPartMetadata(context.Background())
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	t.Logf("wide64 compact ingest: rows=%d l0_parts=%d peak_budget_bytes=%d (%.1f B/row)",
		numRows, len(parts), peak, float64(peak)/float64(numRows))
	if len(parts) > 2 {
		t.Fatalf("expected compact columnar staging to produce <= 2 L0 parts for 4000x64 under 2 MiB target, got %d", len(parts))
	}
	if peak > 4<<20 {
		t.Fatalf("expected compact staging peak budget <= 4 MiB (vs >40 MiB legacy), got %d bytes", peak)
	}
}

func BenchmarkIngestFiles_WideDurableTSVAndCompact(b *testing.B) {
	for _, tc := range []struct {
		name    string
		numCols int
		numRows int
	}{
		{name: "64cols_100k", numCols: 64, numRows: 100_000},
		{name: "105cols_100k", numCols: 105, numRows: 100_000},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cols := make([]ColumnStoreColumn, 0, tc.numCols)
			colNames := make([]string, 0, tc.numCols)
			for i := 0; i < tc.numCols; i++ {
				name := fmt.Sprintf("c%03d", i)
				var vt ColumnStoreValueType
				switch i % 6 {
				case 0:
					vt = ColumnStoreValueInt64
				case 1:
					vt = ColumnStoreValueString
				case 2:
					vt = ColumnStoreValueInt32
				case 3:
					vt = ColumnStoreValueInt16
				case 4:
					vt = ColumnStoreValueUint16
				case 5:
					vt = ColumnStoreValueInt8
				}
				cols = append(cols, ColumnStoreColumn{
					Name:       name,
					Path:       name,
					ValueType:  vt,
					Owner:      TypedStorageOwnerColumnPart,
					Dictionary: vt == ColumnStoreValueString,
				})
				colNames = append(colNames, name)
			}

			tsvDir := b.TempDir()
			tsvPath := filepath.Join(tsvDir, tc.name+".tsv")
			f, err := os.Create(tsvPath)
			if err != nil {
				b.Fatalf("create tsv: %v", err)
			}
			var line strings.Builder
			for r := 0; r < tc.numRows; r++ {
				line.Reset()
				for c := 0; c < tc.numCols; c++ {
					if c > 0 {
						line.WriteByte('\t')
					}
					switch cols[c].ValueType {
					case ColumnStoreValueString:
						if c%12 == 1 {
							fmt.Fprintf(&line, "https://example.com/path/%d/item/%d?q=val_%d", r%500, r%5000, r%100)
						} else {
							fmt.Fprintf(&line, "cat_%d_%d", c, r%64)
						}
					case ColumnStoreValueInt8:
						fmt.Fprintf(&line, "%d", (r+c)%120-60)
					case ColumnStoreValueInt16:
						fmt.Fprintf(&line, "%d", (r+c)%20000-10000)
					case ColumnStoreValueUint16:
						fmt.Fprintf(&line, "%d", (r+c)%60000)
					case ColumnStoreValueInt32:
						fmt.Fprintf(&line, "%d", r*7+c)
					default:
						fmt.Fprintf(&line, "%d", int64(r)*1000+int64(c))
					}
				}
				line.WriteByte('\n')
				if _, err := f.WriteString(line.String()); err != nil {
					_ = f.Close()
					b.Fatalf("write tsv: %v", err)
				}
			}
			if err := f.Close(); err != nil {
				b.Fatalf("close tsv: %v", err)
			}
			tsvInfo, err := os.Stat(tsvPath)
			if err != nil {
				b.Fatalf("stat tsv: %v", err)
			}
			tsvBytes := tsvInfo.Size()

			b.ReportAllocs()
			b.ResetTimer()
			var (
				totalIngestDur  time.Duration
				totalCompactDur time.Duration
				totalL0Parts    int
				totalWALBytes   int64
			)
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				dbDir := b.TempDir()
				d := openDurableCommandWALBulkTestDB(b, dbDir)
				mgr := NewCollectionManager(d)
				_, err := mgr.CreateCollection(&CollectionMeta{
					Name: "hits",
					Options: CollectionOptions{
						DocumentFormat:               DocumentFormatJSON,
						PrimaryLayout:                PrimaryLayoutColumnShredded,
						DisableIndexedWriteMemtables: true,
						ColumnStore: &ColumnStoreConfig{
							Enabled:                 true,
							OmitPrimaryKeyIndex:     true,
							Columns:                 cols,
							SortKey:                 []ColumnSortKey{{Column: "c001"}, {Column: "c000"}},
							RetainedPayload:         ColumnRetainedPayloadNonColumn,
							RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
							TypedColumnCompression:  TypedColumnCompressionMinLZ,
							ProfileSupport:          ColumnStoreProfileDurableOnly,
						},
					},
				})
				if err != nil {
					b.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection("hits")
				if err != nil {
					b.Fatalf("OpenCollection: %v", err)
				}
				b.StartTimer()
				t0 := time.Now()
				res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
					Format:       IngestFilesFormatTSV,
					OnError:      IngestFilesOnErrorStop,
					Workers:      runtime.GOMAXPROCS(0),
					TSVColumns:   colNames,
					TSVHasHeader: false,
				})
				ingestDur := time.Since(t0)
				b.StopTimer()
				if err != nil {
					b.Fatalf("IngestFiles: %v", err)
				}
				if res.RowsInserted != int64(tc.numRows) {
					b.Fatalf("RowsInserted=%d want %d", res.RowsInserted, tc.numRows)
				}
				parts, err := col.InspectTypedColumnPartMetadata(context.Background())
				if err != nil {
					b.Fatalf("InspectTypedColumnPartMetadata: %v", err)
				}
				walBytes := totalWALBytesInDir(b, dbDir)
				tc0 := time.Now()
				_, err = col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
					MergeInsertOnlyParts: true,
					GlobalSortMerge:      true,
				})
				compactDur := time.Since(tc0)
				if err != nil {
					b.Fatalf("ColumnStoreCompact: %v", err)
				}
				totalIngestDur += ingestDur
				totalCompactDur += compactDur
				totalL0Parts += len(parts)
				totalWALBytes += walBytes
				_ = mgr.Close()
				_ = d.Close()
			}
			avgIngestSec := totalIngestDur.Seconds() / float64(b.N)
			b.ReportMetric(float64(tc.numRows)/avgIngestSec, "rows/s")
			b.ReportMetric(float64(tsvBytes)/(1024*1024)/avgIngestSec, "MB/s")
			b.ReportMetric(float64(totalL0Parts)/float64(b.N), "l0_parts")
			b.ReportMetric(float64(totalWALBytes)/float64(b.N), "wal_bytes")
			b.ReportMetric(float64(totalCompactDur.Milliseconds())/float64(b.N), "compact_ms")
		})
	}
}
