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
	"strings"
	"sync"
	"testing"
	"time"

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

	var wantI64Sum int64
	var wantF64Sum float64
	var wantTrueCount int64
	var wantNullI64Count int64
	var wantNonNullI64Sum int64
	var wantNullStrCount int64
	var wantStrTag0Count int64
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
		if r%17 == 0 {
			wantStrTag0Count++
		}
		wantI64Sum += i64
		wantF64Sum += f64
		if bVal {
			wantTrueCount++
		}
		ni64Str := `\N`
		if r%5 != 0 {
			ni64Str = fmt.Sprintf("%d", r*2)
			wantNonNullI64Sum += int64(r * 2)
		} else {
			wantNullI64Count++
		}
		nstrStr := `\N`
		if r%7 != 0 {
			nstrStr = fmt.Sprintf("opt_%d", r%11)
		} else {
			wantNullStrCount++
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
			mu            sync.Mutex
			gotRows       int64
			gotI64Sum     int64
			gotF64Sum     float64
			gotTrueCount  int64
			gotNullI64    int64
			gotNonNullI64 int64
			gotNullStr    int64
			gotStrTag0    int64
			gotUnboundVal int64
		)
		projCols := []string{"c_i64", "c_f64", "c_bool", "c_str", "c_ni64", "c_nstr", "c_unbound"}
		_, err = rcol.ScanProjectedColumnsParallel(context.Background(), projCols, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
			mu.Lock()
			defer mu.Unlock()
			gotRows += int64(batch.Rows)
			for row := 0; row < batch.Rows; row++ {
				gotI64Sum += batch.Columns[0].Int64s[row]
				gotF64Sum += batch.Columns[1].Float64s[row]
				if batch.Columns[2].Bools[row] {
					gotTrueCount++
				}
				if bulkTestProjectedStringAt(batch.Columns[3], row) == "tag_00" {
					gotStrTag0++
				}
				if batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[row] {
					gotNullI64++
				} else {
					gotNonNullI64 += batch.Columns[4].Int64s[row]
				}
				if batch.Columns[5].Valid != nil && !batch.Columns[5].Valid[row] {
					gotNullStr++
				}
				if batch.Columns[6].Valid == nil || batch.Columns[6].Valid[row] {
					gotUnboundVal++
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
		if gotI64Sum != wantI64Sum {
			t.Fatalf("%s c_i64 sum=%d want %d", label, gotI64Sum, wantI64Sum)
		}
		if math.Abs(gotF64Sum-wantF64Sum) > 1e-6 {
			t.Fatalf("%s c_f64 sum=%f want %f", label, gotF64Sum, wantF64Sum)
		}
		if gotTrueCount != wantTrueCount {
			t.Fatalf("%s c_bool true=%d want %d", label, gotTrueCount, wantTrueCount)
		}
		if gotNullI64 != wantNullI64Count || gotNonNullI64 != wantNonNullI64Sum {
			t.Fatalf("%s c_ni64 nulls=%d sum=%d want nulls=%d sum=%d", label, gotNullI64, gotNonNullI64, wantNullI64Count, wantNonNullI64Sum)
		}
		if gotNullStr != wantNullStrCount {
			t.Fatalf("%s c_nstr nulls=%d want %d", label, gotNullStr, wantNullStrCount)
		}
		if gotStrTag0 != wantStrTag0Count {
			t.Fatalf("%s c_str tag_00=%d want %d", label, gotStrTag0, wantStrTag0Count)
		}
		if gotUnboundVal != 0 {
			t.Fatalf("%s c_unbound expected all missing/null, got %d valid", label, gotUnboundVal)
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

	checkSum := func(stage string, c *Collection) {
		t.Helper()
		var mu sync.Mutex
		var gotRows, gotSum int64
		_, err := c.ScanProjectedColumnsParallel(context.Background(), []string{"val"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
			mu.Lock()
			defer mu.Unlock()
			gotRows += int64(batch.Rows)
			for _, v := range batch.Columns[0].Int64s[:batch.Rows] {
				gotSum += v
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s scan: %v", stage, err)
		}
		if gotRows != wantRows || gotSum != wantSum {
			t.Fatalf("%s got rows=%d sum=%d want rows=%d sum=%d", stage, gotRows, gotSum, wantRows, wantSum)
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
