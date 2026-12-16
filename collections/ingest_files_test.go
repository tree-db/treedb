package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/tree-db/compress/gzip"
	backenddb "treedb.dev/engine/db"
)

func ingestFilesOpenTestManager(t *testing.T) *CollectionManager {
	t.Helper()
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend db: %v", err)
	}
	mgr := NewCollectionManager(db)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = db.Close()
	})
	return mgr
}

func ingestFilesWritePlain(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func ingestFilesWriteGzip(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(content)); err != nil {
		t.Fatalf("gzip write %s: %v", path, err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close %s: %v", path, err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write gzip %s: %v", path, err)
	}
}

func ingestFilesCreateCollection(t *testing.T, mgr *CollectionManager, name string, opts CollectionOptions) *Collection {
	t.Helper()
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: opts}); err != nil {
		t.Fatalf("CreateCollection(%q): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%q): %v", name, err)
	}
	return col
}

func ingestFilesReadAllDocs(t *testing.T, col *Collection) map[string]string {
	t.Helper()
	out := make(map[string]string)
	records, _, err := col.ScanDocuments(10000)
	if err != nil {
		t.Fatalf("ScanDocuments: %v", err)
	}
	for _, rec := range records {
		out[string(rec.ID)] = string(rec.Document)
	}
	return out
}

func TestIngestFiles_MultiFormatGlobAndParallelParity(t *testing.T) {
	dataDir := t.TempDir()

	// Create 6 small files across .json.gz, .ndjson, .jsonl, and .tsv.
	var gz1, gz2, nd1, jl1 strings.Builder
	for i := 0; i < 25; i++ {
		fmt.Fprintf(&gz1, `{"_id":"gz1_%03d","src":"gz1","n":%d}`+"\n", i, i)
		fmt.Fprintf(&gz2, `{"_id":"gz2_%03d","src":"gz2","n":%d}`+"\n", i, i+100)
		fmt.Fprintf(&nd1, `{"_id":"nd1_%03d","src":"nd1","n":%d}`+"\n", i, i+200)
		fmt.Fprintf(&jl1, `{"_id":"jl1_%03d","src":"jl1","n":%d}`+"\n", i, i+300)
	}
	ingestFilesWriteGzip(t, filepath.Join(dataDir, "part_01.json.gz"), gz1.String())
	ingestFilesWriteGzip(t, filepath.Join(dataDir, "part_02.json.gz"), gz2.String())
	ingestFilesWritePlain(t, filepath.Join(dataDir, "part_03.ndjson"), nd1.String())
	ingestFilesWritePlain(t, filepath.Join(dataDir, "part_04.jsonl"), jl1.String())

	var tsv1, tsv2 strings.Builder
	tsv1.WriteString("_id\tsrc\tlabel\n")
	tsv2.WriteString("_id\tsrc\tlabel\n")
	for i := 0; i < 15; i++ {
		fmt.Fprintf(&tsv1, "tsv1_%03d\ttsv1\tval_%d\n", i, i)
		if i%3 == 0 {
			fmt.Fprintf(&tsv2, "tsv2_%03d\ttsv2\t\\N\n", i)
		} else {
			fmt.Fprintf(&tsv2, "tsv2_%03d\ttsv2\tline\\t%d\n", i, i)
		}
	}
	ingestFilesWritePlain(t, filepath.Join(dataDir, "part_05.tsv"), tsv1.String())
	ingestFilesWriteGzip(t, filepath.Join(dataDir, "part_06.tsv.gz"), tsv2.String())

	patterns := []string{
		filepath.Join(dataDir, "*.json.gz"),
		filepath.Join(dataDir, "*.ndjson"),
		filepath.Join(dataDir, "*.jsonl"),
		filepath.Join(dataDir, "*.tsv"),
		filepath.Join(dataDir, "*.tsv.gz"),
	}

	// Run with Workers=1 and Workers=4 into separate collections and compare exact parity.
	mgr1 := ingestFilesOpenTestManager(t)
	col1 := ingestFilesCreateCollection(t, mgr1, "events_w1", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res1, err := col1.IngestFiles(context.Background(), patterns, IngestFilesOptions{
		Workers:   1,
		BatchSize: 256_000,
	})
	if err != nil {
		t.Fatalf("IngestFiles(Workers=1): %v", err)
	}

	mgr4 := ingestFilesOpenTestManager(t)
	col4 := ingestFilesCreateCollection(t, mgr4, "events_w4", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res4, err := col4.IngestFiles(context.Background(), patterns, IngestFilesOptions{
		Workers:   4,
		BatchSize: 256_000,
	})
	if err != nil {
		t.Fatalf("IngestFiles(Workers=4): %v", err)
	}

	const wantRows = 25*4 + 15*2 // 130
	if res1.FilesProcessed != 6 || res4.FilesProcessed != 6 {
		t.Fatalf("FilesProcessed w1=%d w4=%d, want 6", res1.FilesProcessed, res4.FilesProcessed)
	}
	if res1.RowsInserted != wantRows || res4.RowsInserted != wantRows {
		t.Fatalf("RowsInserted w1=%d w4=%d, want %d", res1.RowsInserted, res4.RowsInserted, wantRows)
	}
	if res1.RowsSkipped != 0 || res4.RowsSkipped != 0 {
		t.Fatalf("RowsSkipped w1=%d w4=%d, want 0", res1.RowsSkipped, res4.RowsSkipped)
	}
	if res1.BytesRead <= 0 || res1.BytesRead != res4.BytesRead {
		t.Fatalf("BytesRead mismatch w1=%d w4=%d", res1.BytesRead, res4.BytesRead)
	}
	if res1.WallDuration <= 0 || res4.WallDuration <= 0 {
		t.Fatalf("expected positive WallDuration, got w1=%v w4=%v", res1.WallDuration, res4.WallDuration)
	}

	docs1 := ingestFilesReadAllDocs(t, col1)
	docs4 := ingestFilesReadAllDocs(t, col4)
	if !reflect.DeepEqual(docs1, docs4) {
		t.Fatalf("Workers=1 vs Workers=4 document parity mismatch (len w1=%d w4=%d)", len(docs1), len(docs4))
	}
}

func TestIngestFiles_OnErrorStopVsIgnore(t *testing.T) {
	dataDir := t.TempDir()
	content := strings.Join([]string{
		`{"_id":"ok1","v":1}`,
		`not valid json`,
		`[1,2,3]`,
		`{"_id":"dup","_id":"dup2","v":2}`,
		`{"_id":"ok2","v":3}`,
		``,
	}, "\n")
	filePath := filepath.Join(dataDir, "mixed.ndjson")
	ingestFilesWritePlain(t, filePath, content)

	// ON_ERROR stop (default) must fail.
	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "stop_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colStop.IngestFiles(context.Background(), []string{filePath}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 2,
	}); err == nil {
		t.Fatal("expected error under ON_ERROR=stop, got nil")
	}

	// ON_ERROR ignore must skip malformed rows and ingest valid rows.
	mgrIgnore := ingestFilesOpenTestManager(t)
	colIgnore := ingestFilesCreateCollection(t, mgrIgnore, "ignore_col", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res, err := colIgnore.IngestFiles(context.Background(), []string{filePath}, IngestFilesOptions{
		OnError: IngestFilesOnErrorIgnore,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(ON_ERROR=ignore): %v", err)
	}
	if res.RowsInserted != 2 || res.RowsSkipped != 3 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=2 skipped=3", res.RowsInserted, res.RowsSkipped)
	}
	docs := ingestFilesReadAllDocs(t, colIgnore)
	if len(docs) != 2 || docs["ok1"] == "" || docs["ok2"] == "" {
		t.Fatalf("unexpected docs after ON_ERROR=ignore: %v", docs)
	}
}

func TestIngestFiles_PreparedBatchAndRowSchemaAndCancel(t *testing.T) {
	dataDir := t.TempDir()
	for f := 0; f < 4; f++ {
		var sb strings.Builder
		for r := 0; r < 30; r++ {
			id := f*100 + r
			fmt.Fprintf(&sb, "%d\tuser_%d\t%.1f\n", id, id, float64(id)*0.5)
		}
		ingestFilesWritePlain(t, filepath.Join(dataDir, fmt.Sprintf("rows_%02d.tsv", f)), sb.String())
	}

	// 1. RowSchema TSV ingest with Workers=4 and small BatchSize (exercises multi-batch RowSchema path).
	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
			{Name: "score", Type: RowColFloat64, Nullable: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "users_row", opts)
	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dataDir, "rows_*.tsv")}, IngestFilesOptions{
		Format:    IngestFilesFormatTSV,
		Workers:   4,
		BatchSize: 25,
	})
	if err != nil {
		t.Fatalf("IngestFiles(RowSchema TSV): %v", err)
	}
	if res.FilesProcessed != 4 || res.RowsInserted != 120 {
		t.Fatalf("RowSchema TSV got files=%d rows=%d, want 4/120", res.FilesProcessed, res.RowsInserted)
	}

	// 2. Small BatchSize <= preparedInsertMaxRows on JSON collection (exercises PrepareInsertBatchOwned / fallback).
	var jsonBuf strings.Builder
	for i := 0; i < 60; i++ {
		fmt.Fprintf(&jsonBuf, `{"_id":"p_%03d","v":%d}`+"\n", i, i)
	}
	jsonPath := filepath.Join(dataDir, "prep.ndjson")
	ingestFilesWritePlain(t, jsonPath, jsonBuf.String())

	colPrep := ingestFilesCreateCollection(t, mgr, "prep_json", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	prepRes, err := colPrep.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Workers:   2,
		BatchSize: 20,
	})
	if err != nil {
		t.Fatalf("IngestFiles(prepared path): %v", err)
	}
	if prepRes.RowsInserted != 60 {
		t.Fatalf("prepared path rows=%d, want 60", prepRes.RowsInserted)
	}

	// 3. Context cancellation must fail promptly.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := colPrep.IngestFiles(ctx, []string{jsonPath}, IngestFilesOptions{Workers: 2}); err == nil {
		t.Fatal("expected context canceled error, got nil")
	}

	// 4. Deterministic sorted glob expansion check.
	expanded, err := ExpandIngestFilePatterns([]string{filepath.Join(dataDir, "rows_*.tsv")})
	if err != nil {
		t.Fatalf("ExpandIngestFilePatterns: %v", err)
	}
	if !sort.StringsAreSorted(expanded) || len(expanded) != 4 {
		t.Fatalf("expected 4 deterministically sorted files, got %v", expanded)
	}
}

func TestIngestFiles_NoStdlibGzipInProduction(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "ingest_files.go", nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse ingest_files.go: %v", err)
	}
	hasSnissnGzip := false
	for _, imp := range f.Imports {
		path := strings.Trim(imp.Path.Value, `"`)
		if path == "compress/gzip" {
			t.Fatal("ingest_files.go MUST NOT import stdlib compress/gzip; use github.com/tree-db/compress/gzip")
		}
		if path == "github.com/tree-db/compress/gzip" {
			hasSnissnGzip = true
		}
	}
	if !hasSnissnGzip {
		t.Fatal("expected ingest_files.go to import github.com/tree-db/compress/gzip")
	}
}

func TestIngestFiles_RowColJSONPreservesEscapedStrings(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "escaped.ndjson")
	content := strings.Join([]string{
		`{"id":1,"payload":"a\nb"}`,
		`{"id":2,"payload":"quote\"slash\\tab\t"}`,
		`{"id":3,"payload":{"nested":"x\ny"}}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "payload", Type: RowColJSON},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "json_escaped_rows", opts)

	res, err := col.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != 3 {
		t.Fatalf("RowsInserted=%d, want 3", res.RowsInserted)
	}

	// Verify decoded string values preserve escapes without double-escaping.
	checkStringPayload := func(id int64, want string) {
		t.Helper()
		pkBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pkBytes, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		var got string
		if err := json.Unmarshal(row[1].Bytes, &got); err != nil {
			t.Fatalf("unmarshal payload %d (%q): %v", id, string(row[1].Bytes), err)
		}
		if got != want {
			t.Fatalf("doc %d payload = %q (raw=%q), want %q", id, got, string(row[1].Bytes), want)
		}
	}
	checkStringPayload(1, "a\nb")
	checkStringPayload(2, "quote\"slash\\tab\t")
}

func TestIngestFiles_RowColBytesDecodesBase64JSON(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "bytes.ndjson")
	content := strings.Join([]string{
		`{"id":1,"payload":"aGk="}`,
		`{"id":2,"payload":"\/\/8="}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "payload", Type: RowColBytes},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "bytes_b64_rows", opts)

	res, err := col.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	checkBytes := func(id int64, want []byte) {
		t.Helper()
		pkBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pkBytes, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		if !bytes.Equal(row[1].Bytes, want) {
			t.Fatalf("doc %d payload = %x (%q), want %x (%q)", id, row[1].Bytes, string(row[1].Bytes), want, string(want))
		}
	}
	checkBytes(1, []byte("hi"))
	checkBytes(2, []byte{0xff, 0xff})
}

func TestIngestFiles_TemplateV1WithRLS(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "rls_docs.ndjson")
	content := strings.Join([]string{
		`{"_id":"d1","tenant_id":"acme","msg":"first"}`,
		`{"_id":"d2","tenant_id":"acme","msg":"second"}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "rls_template_v1", CollectionOptions{
		DocumentFormat: DocumentFormatTemplateV1,
	})
	mgr.SetCollectionRLSPolicy("rls_template_v1", RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
	})

	ctx := WithPrincipal(context.Background(), Principal{TenantID: "acme"})
	res, err := col.IngestFiles(ctx, []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(TemplateV1 + RLS): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	// Verify both records are readable under the matching tenant principal.
	for _, id := range []string{"d1", "d2"} {
		if _, err := col.GetContext(ctx, []byte(id)); err != nil {
			t.Fatalf("GetContext(%q): %v", id, err)
		}
	}
}

func TestIngestFiles_RowColFloat32VectorJSONAndTSV(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "vecs.ndjson")
	tsvPath := filepath.Join(dataDir, "vecs.tsv")
	ingestFilesWritePlain(t, jsonPath, `{"id":1,"emb":[0.1,0.2,0.3]}`+"\n")
	ingestFilesWritePlain(t, tsvPath, "2\t[0.4,0.5,0.6]\n")

	mgr := ingestFilesOpenTestManager(t)
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "emb", Type: RowColFloat32Vector},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := ingestFilesCreateCollection(t, mgr, "vec_rows", opts)

	res, err := col.IngestFiles(context.Background(), []string{jsonPath, tsvPath}, IngestFilesOptions{
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(RowColFloat32Vector): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	checkVec := func(id int64, want []float32) {
		t.Helper()
		pkBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pkBytes, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		if !reflect.DeepEqual(row[1].Float32Vector, want) {
			t.Fatalf("doc %d emb = %v, want %v", id, row[1].Float32Vector, want)
		}
	}
	checkVec(1, []float32{0.1, 0.2, 0.3})
	checkVec(2, []float32{0.4, 0.5, 0.6})

	// Null vector elements must be rejected under ON_ERROR=stop and skipped under ON_ERROR=ignore (both JSON & TSV).
	nullJSON := filepath.Join(dataDir, "null_vec.ndjson")
	nullTSV := filepath.Join(dataDir, "null_vec.tsv")
	ingestFilesWritePlain(t, nullJSON, "{\"id\":10,\"emb\":[0.1,0.2]}\n{\"id\":11,\"emb\":[0.1,null]}\n")
	ingestFilesWritePlain(t, nullTSV, "12\t[0.3,null]\n13\t[0.3,0.4]\n")

	if _, err := col.IngestFiles(context.Background(), []string{nullJSON}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for JSON vector with null element under ON_ERROR=stop, got nil")
	}
	if _, err := col.IngestFiles(context.Background(), []string{nullTSV}, IngestFilesOptions{
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for TSV vector with null element under ON_ERROR=stop, got nil")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "vec_null_ignore", opts)
	ignRes, err := colIgn.IngestFiles(context.Background(), []string{nullJSON, nullTSV}, IngestFilesOptions{
		OnError: IngestFilesOnErrorIgnore,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(null vec ON_ERROR=ignore): %v", err)
	}
	if ignRes.RowsInserted != 2 || ignRes.RowsSkipped != 2 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=2 skipped=2", ignRes.RowsInserted, ignRes.RowsSkipped)
	}
}

func TestIngestFiles_RowSchemaJSONRejectsUnknownFields(t *testing.T) {
	dataDir := t.TempDir()
	jsonPath := filepath.Join(dataDir, "unknown_field.ndjson")
	content := strings.Join([]string{
		`{"id":1,"name":"ok"}`,
		`{"id":2,"name":"typo","extra_col":123}`,
		`{"_id":"ignored_synth","id":3,"name":"synth_ok"}`,
	}, "\n") + "\n"
	ingestFilesWritePlain(t, jsonPath, content)

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}

	// ON_ERROR stop must reject unknown fields.
	mgrStop := ingestFilesOpenTestManager(t)
	colStop := ingestFilesCreateCollection(t, mgrStop, "unknown_stop", opts)
	if _, err := colStop.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for unknown RowSchema JSON field under ON_ERROR=stop, got nil")
	}

	// ON_ERROR ignore must skip the unknown-field row and insert the 2 valid rows.
	mgrIgnore := ingestFilesOpenTestManager(t)
	colIgnore := ingestFilesCreateCollection(t, mgrIgnore, "unknown_ignore", opts)
	res, err := colIgnore.IngestFiles(context.Background(), []string{jsonPath}, IngestFilesOptions{
		Format:  IngestFilesFormatNDJSON,
		OnError: IngestFilesOnErrorIgnore,
		Workers: 2,
	})
	if err != nil {
		t.Fatalf("IngestFiles(ON_ERROR=ignore): %v", err)
	}
	if res.RowsInserted != 2 || res.RowsSkipped != 1 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=2 skipped=1", res.RowsInserted, res.RowsSkipped)
	}
}

func TestIngestFiles_TSVOctalHexAndByteaDecoding(t *testing.T) {
	dataDir := t.TempDir()
	tsvPath := filepath.Join(dataDir, "escapes.tsv")
	// Row 1: TEXT `\101\x42` -> "AB", BYTEA `\\x6869` -> "hi"
	// Row 2: TEXT `hello` -> "hello", BYTEA `\\000\\377` -> {0x00, 0xff}
	content := "1\t\\101\\x42\t\\\\x6869\n2\thello\t\\\\000\\\\377\n"
	ingestFilesWritePlain(t, tsvPath, content)

	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "txt", Type: RowColString},
			{Name: "bin", Type: RowColBytes},
		},
		OrderedPrimaryKeyIDs: true,
	}
	opts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "tsv_escapes", opts)

	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(TSV escapes): %v", err)
	}
	if res.RowsInserted != 2 {
		t.Fatalf("RowsInserted=%d, want 2", res.RowsInserted)
	}

	checkRow := func(id int64, wantTxt string, wantBin []byte) {
		t.Helper()
		pk, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(id))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", id, err)
		}
		row, found, err := col.GetRow(pk, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%d): found=%v err=%v", id, found, err)
		}
		if row[1].String != wantTxt {
			t.Fatalf("row %d txt = %q, want %q", id, row[1].String, wantTxt)
		}
		if !bytes.Equal(row[2].Bytes, wantBin) {
			t.Fatalf("row %d bin = %x (%q), want %x (%q)", id, row[2].Bytes, string(row[2].Bytes), wantBin, string(wantBin))
		}
	}
	checkRow(1, "AB", []byte("hi"))
	checkRow(2, "hello", []byte{0x00, 0xff})

	// Invalid bytea (`\\xzz`) must fail under ON_ERROR=stop and be skipped under ON_ERROR=ignore.
	badPath := filepath.Join(dataDir, "bad_bytea.tsv")
	ingestFilesWritePlain(t, badPath, "3\tok\t\\\\xzz\n4\tgood\t\\\\x6f6b\n")
	if _, err := col.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		OnError: IngestFilesOnErrorStop,
		Workers: 1,
	}); err == nil {
		t.Fatal("expected error for invalid TSV bytea under ON_ERROR=stop, got nil")
	}

	mgrIgn := ingestFilesOpenTestManager(t)
	colIgn := ingestFilesCreateCollection(t, mgrIgn, "tsv_bad_bytea_ign", opts)
	ignRes, err := colIgn.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		OnError: IngestFilesOnErrorIgnore,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(bad bytea ON_ERROR=ignore): %v", err)
	}
	if ignRes.RowsInserted != 1 || ignRes.RowsSkipped != 1 {
		t.Fatalf("got inserted=%d skipped=%d, want inserted=1 skipped=1", ignRes.RowsInserted, ignRes.RowsSkipped)
	}

	// Single-column TSV must preserve empty-string data lines (`first\n\nthird\n` -> 3 rows).
	singleSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "v", Type: RowColString},
		},
	}
	singleOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: singleSchema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine(single): %v", err)
	}
	mgrSingle := ingestFilesOpenTestManager(t)
	colSingle := ingestFilesCreateCollection(t, mgrSingle, "single_col_tsv", singleOpts)
	singlePath := filepath.Join(dataDir, "single.tsv")
	ingestFilesWritePlain(t, singlePath, "first\n\nthird\n")
	singleRes, err := colSingle.IngestFiles(context.Background(), []string{singlePath}, IngestFilesOptions{
		Format:  IngestFilesFormatTSV,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("IngestFiles(single-column TSV): %v", err)
	}
	if singleRes.RowsInserted != 3 {
		t.Fatalf("single-column TSV RowsInserted=%d, want 3", singleRes.RowsInserted)
	}
	recs, _, err := colSingle.ScanDocuments(100)
	if err != nil {
		t.Fatalf("ScanDocuments(single_col_tsv): %v", err)
	}
	var gotVals []string
	for _, rec := range recs {
		row, found, err := colSingle.GetRow(rec.ID, nil)
		if err != nil || !found {
			t.Fatalf("GetRow(%q): found=%v err=%v", string(rec.ID), found, err)
		}
		gotVals = append(gotVals, row[0].String)
	}
	sort.Strings(gotVals)
	wantVals := []string{"", "first", "third"}
	if !reflect.DeepEqual(gotVals, wantVals) {
		t.Fatalf("single-column TSV values = %q, want %q", gotVals, wantVals)
	}
}

func TestIngestFiles_RejectsNonRegularFIFO(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("FIFO test requires unix mkfifo")
	}
	dir := t.TempDir()
	fifoPath := filepath.Join(dir, "pipe.ndjson")
	if out, err := exec.Command("mkfifo", fifoPath).CombinedOutput(); err != nil {
		t.Skipf("mkfifo unavailable: %v (%s)", err, strings.TrimSpace(string(out)))
	}

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "fifo_guard", CollectionOptions{DocumentFormat: DocumentFormatJSON})

	cases := []struct {
		name     string
		patterns []string
		opts     IngestFilesOptions
	}{
		{
			name:     "literal",
			patterns: []string{fifoPath},
			opts:     IngestFilesOptions{Workers: 1},
		},
		{
			name:     "glob",
			patterns: []string{filepath.Join(dir, "*.ndjson")},
			opts:     IngestFilesOptions{Workers: 1},
		},
		{
			name:     "literal_paths_flag",
			patterns: []string{fifoPath},
			opts:     IngestFilesOptions{Workers: 1, LiteralPaths: true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := col.IngestFiles(context.Background(), tc.patterns, tc.opts)
			if err == nil {
				t.Fatalf("expected error for FIFO path (%s), got nil", tc.name)
			}
			if !strings.Contains(err.Error(), "not a regular file") {
				t.Fatalf("expected 'not a regular file' error for FIFO (%s), got: %v", tc.name, err)
			}
		})
	}
}

func TestIngestFiles_LargeBatchPreparedAndPipelinedSeal(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "large_prep",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("large_prep")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("open collection: %v", err)
	}

	const (
		numFiles    = 4
		rowsPerFile = 5000 // 20,000 rows total (> old 16,384 preparedInsertMaxRows)
		totalRows   = numFiles * rowsPerFile
	)
	for f := 0; f < numFiles; f++ {
		var sb strings.Builder
		for r := 0; r < rowsPerFile; r++ {
			fmt.Fprintf(&sb, "{\"f\":%d,\"r\":%d,\"msg\":\"hello-%d-%d\"}\n", f, r, f, r)
		}
		p := filepath.Join(dir, fmt.Sprintf("part_%02d.ndjson", f))
		if err := os.WriteFile(p, []byte(sb.String()), 0644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dir, "part_*.ndjson")}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		Workers:   4,
		BatchSize: 20_000,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != totalRows || res.FilesProcessed != numFiles {
		t.Fatalf("got %+v, want rows=%d files=%d", res, totalRows, numFiles)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("close mgr: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	d2, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("large_prep")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}
	cnt, err := col2.EstimatedDocumentCount()
	if err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if cnt != totalRows {
		t.Fatalf("post-reopen count=%d, want %d", cnt, totalRows)
	}
}

func TestIngestFiles_PrebuiltColumnStoreParallelAndReopen(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("mkdir dbDir: %v", err)
	}
	enableColumnRetainedPlacementCommandWAL(t, dbDir)
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{
		Name: "events_col",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				AssetManager: &ColumnAssetManagerConfig{
					Namespace: "events_col",
				},
				Columns: []ColumnStoreColumn{
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
					{Name: "seq", Path: "seq", ValueType: ColumnStoreValueInt64},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("events_col")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("open collection: %v", err)
	}
	if !col.canPrebuildIngestColumnBatch(col.Meta()) {
		_ = mgr.Close()
		_ = d.Close()
		t.Fatalf("expected canPrebuildIngestColumnBatch=true for semantic-stream-v1 column store")
	}

	const (
		numFiles    = 4
		rowsPerFile = 400
		totalRows   = numFiles * rowsPerFile
	)
	for f := 0; f < numFiles; f++ {
		var sb strings.Builder
		for r := 0; r < rowsPerFile; r++ {
			fmt.Fprintf(&sb, "{\"kind\":\"k%d\",\"seq\":%d,\"payload\":\"row-%d-%d\"}\n", r%5, f*rowsPerFile+r, f, r)
		}
		sb.WriteString("{not valid json\n")
		sb.WriteString("{\"kind\":\"bad\", }\n")
		p := filepath.Join(dir, fmt.Sprintf("col_%02d.ndjson", f))
		if err := os.WriteFile(p, []byte(sb.String()), 0644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
	}

	res, err := col.IngestFiles(context.Background(), []string{filepath.Join(dir, "col_*.ndjson")}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		OnError:   IngestFilesOnErrorIgnore,
		Workers:   4,
		BatchSize: 250,
	})
	if err != nil {
		t.Fatalf("IngestFiles: %v", err)
	}
	if res.RowsInserted != totalRows || res.RowsSkipped != 2*numFiles || res.FilesProcessed != numFiles {
		t.Fatalf("got %+v, want rows=%d skipped=%d files=%d", res, totalRows, 2*numFiles, numFiles)
	}

	// Escaped unicode _id (\u005fid) must still be extracted cleanly.
	escPath := filepath.Join(dir, "esc.ndjson")
	if err := os.WriteFile(escPath, []byte("{\"\\u005fid\":\"esc1\",\"kind\":\"k0\",\"seq\":9999}\n"), 0644); err != nil {
		t.Fatalf("write esc file: %v", err)
	}
	escRes, err := col.IngestFiles(context.Background(), []string{escPath}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		Workers:   1,
		BatchSize: 10,
	})
	if err != nil || escRes.RowsInserted != 1 {
		t.Fatalf("escaped _id ingest: res=%+v err=%v", escRes, err)
	}
	if doc, err := col.Get([]byte("esc1")); err != nil || len(doc) == 0 {
		t.Fatalf("Get(esc1) len=%d err=%v", len(doc), err)
	}

	// Duplicate explicit _id inside a single prebuilt batch must be rejected.
	dupPath := filepath.Join(dir, "dup.ndjson")
	if err := os.WriteFile(dupPath, []byte("{\"_id\":\"dup1\",\"kind\":\"a\",\"seq\":1}\n{\"_id\":\"dup1\",\"kind\":\"b\",\"seq\":2}\n"), 0644); err != nil {
		t.Fatalf("write dup file: %v", err)
	}
	if _, err := col.IngestFiles(context.Background(), []string{dupPath}, IngestFilesOptions{
		Format:    IngestFilesFormatNDJSON,
		Workers:   1,
		BatchSize: 10,
	}); !errors.Is(err, ErrDuplicateDocumentID) {
		t.Fatalf("expected ErrDuplicateDocumentID for duplicate _id in prebuilt batch, got: %v", err)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("close mgr: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	d2, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	defer func() { _ = mgr2.Close() }()
	col2, err := mgr2.OpenCollection("events_col")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}
	cnt, err := col2.EstimatedDocumentCount()
	if err != nil {
		t.Fatalf("count after reopen: %v", err)
	}
	if cnt != totalRows+1 {
		t.Fatalf("post-reopen count=%d, want %d", cnt, totalRows+1)
	}
}

func TestIngestFiles_TSVTypedColumnStore(t *testing.T) {
	dir := t.TempDir()
	dbDir := filepath.Join(dir, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		t.Fatalf("mkdir dbDir: %v", err)
	}
	enableColumnRetainedPlacementCommandWAL(t, dbDir)
	d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "tsv_typed_col",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				AssetManager:            &ColumnAssetManagerConfig{Namespace: "tsv_typed_col"},
				Columns: []ColumnStoreColumn{
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
					{Name: "seq", Path: "seq", ValueType: ColumnStoreValueInt64},
					{Name: "small", Path: "small", ValueType: ColumnStoreValueInt8},
					{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble},
					{Name: "active", Path: "active", ValueType: ColumnStoreValueBool},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("tsv_typed_col")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	tsvPath := filepath.Join(dir, "rows.tsv")
	tsvData := "a\t42\t127\t3.5\ttrue\nb\t-7\t-128\t0.25\t0\nc\tnotanint\t1\t1.0\ttrue\nd\t99\t128\t1.0\ttrue\n"
	if err := os.WriteFile(tsvPath, []byte(tsvData), 0o644); err != nil {
		t.Fatalf("write tsv: %v", err)
	}
	res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
		Format:     IngestFilesFormatTSV,
		OnError:    IngestFilesOnErrorIgnore,
		TSVColumns: []string{"kind", "seq", "small", "score", "active"},
		Workers:    1,
		BatchSize:  16,
	})
	if err != nil {
		t.Fatalf("IngestFiles TSV typed column store: %v", err)
	}
	if res.RowsInserted != 2 || res.RowsSkipped != 2 {
		t.Fatalf("got %+v, want rows=2 skipped=2", res)
	}
}

func TestIngestFiles_SingleFileParallelLineChunkedParity(t *testing.T) {
	prevChunk := ingestLineChunkBytesOverride.Swap(512)
	defer ingestLineChunkBytesOverride.Store(prevChunk)

	dataDir := t.TempDir()

	// 1. Single multi-chunk .tsv.gz with header, nulls, escapes, CRLF, and no trailing newline.
	var tsvBuf strings.Builder
	tsvBuf.WriteString("_id\tkind\tseq\tsmall\tu32\tscore\tactive\tnote\r\n")
	const nRows = 300
	for i := 0; i < nRows; i++ {
		note := fmt.Sprintf("hello\\trow_%d\\nline", i)
		if i%5 == 0 {
			note = `\N`
		}
		sep := "\n"
		if i%3 == 0 {
			sep = "\r\n"
		}
		if i == nRows-1 {
			sep = "" // exercise EOF without trailing newline
		}
		fmt.Fprintf(&tsvBuf, "id_%04d\tk%d\t%d\t%d\t%d\t%.2f\t%v\t%s%s",
			i, i%7, int64(i*13-500), int8((i%200)-100), uint32(i*17+1), float64(i)*0.25, i%2 == 0, note, sep)
	}
	tsvPlainPath := filepath.Join(dataDir, "wide.tsv")
	tsvGzPath := filepath.Join(dataDir, "wide.tsv.gz")
	ingestFilesWritePlain(t, tsvPlainPath, tsvBuf.String())
	ingestFilesWriteGzip(t, tsvGzPath, tsvBuf.String())

	// 2. Single multi-chunk .ndjson.gz with blank lines & explicit IDs.
	var jsonBuf strings.Builder
	for i := 0; i < nRows; i++ {
		if i%17 == 0 {
			jsonBuf.WriteString("   \n")
		}
		fmt.Fprintf(&jsonBuf, "{\"_id\":\"j_%04d\",\"kind\":\"k%d\",\"seq\":%d,\"small\":%d,\"u32\":%d,\"score\":%.2f,\"active\":%v}\n",
			i, i%7, int64(i*13-500), int8((i%200)-100), uint32(i*17+1), float64(i)*0.25, i%2 == 0)
	}
	jsonGzPath := filepath.Join(dataDir, "wide.ndjson.gz")
	ingestFilesWriteGzip(t, jsonGzPath, jsonBuf.String())

	makeColMeta := func(name string, omitPK bool) *CollectionMeta {
		return &CollectionMeta{
			Name: name,
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutColumnShredded,
				ColumnStore: &ColumnStoreConfig{
					Enabled:                 true,
					OmitPrimaryKeyIndex:     omitPK,
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					AssetManager:            &ColumnAssetManagerConfig{Namespace: name},
					Columns: []ColumnStoreColumn{
						{Name: "_id", Path: "_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart},
						{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
						{Name: "seq", Path: "seq", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "small", Path: "small", ValueType: ColumnStoreValueInt8, Owner: TypedStorageOwnerColumnPart},
						{Name: "u32", Path: "u32", ValueType: ColumnStoreValueUint32, Owner: TypedStorageOwnerColumnPart},
						{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
						{Name: "active", Path: "active", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
						{Name: "note", Path: "note", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}
	}

	type testCase struct {
		name      string
		path      string
		cmdWAL    bool
		omitPK    bool
		opts      IngestFilesOptions
		scanCols  []string
	}
	cases := []testCase{
		{
			name:   "tsv_plain_omit_pk",
			path:   tsvPlainPath,
			cmdWAL: true,
			omitPK: true,
			opts:   IngestFilesOptions{Format: IngestFilesFormatTSV, TSVHasHeader: true, BatchSize: 64},
		},
		{
			name:   "tsv_gz_with_pk",
			path:   tsvGzPath,
			cmdWAL: true,
			omitPK: false,
			opts:   IngestFilesOptions{Format: IngestFilesFormatTSV, TSVHasHeader: true, BatchSize: 64},
		},
		{
			name:   "ndjson_gz_with_pk",
			path:   jsonGzPath,
			cmdWAL: true,
			omitPK: false,
			opts:   IngestFilesOptions{Format: IngestFilesFormatNDJSON, BatchSize: 64},
		},
	}

	scanAll := func(t *testing.T, col *Collection) []string {
		t.Helper()
		var lines []string
		colNames := []string{"_id", "kind", "seq", "small", "u32", "score", "active", "note"}
		_, err := col.ScanProjectedColumnsParallel(context.Background(), colNames, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				idStr := batch.Columns[0].Strings[r]
				if len(batch.Columns[0].Dict) > 0 {
					idStr = batch.Columns[0].Dict[batch.Columns[0].DictCodes[r]]
				}
				kindStr := batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]]
				noteStr := "<NULL>"
				if batch.Columns[7].Valid == nil || batch.Columns[7].Valid[r] {
					noteStr = batch.Columns[7].Dict[batch.Columns[7].DictCodes[r]]
				}
				lines = append(lines, fmt.Sprintf("%s|%s|%d|%d|%d|%.2f|%v|%s",
					idStr, kindStr, batch.Columns[2].Int64s[r], batch.Columns[3].Int64s[r],
					batch.Columns[4].Int64s[r], batch.Columns[5].Float64s[r], batch.Columns[6].Bools[r], noteStr))
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		sort.Strings(lines)
		return lines
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runOne := func(workers int) (IngestFilesResult, []string) {
				dbDir := t.TempDir()
				if tc.cmdWAL {
					enableColumnRetainedPlacementCommandWAL(t, dbDir)
				}
				d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable})
				if err != nil {
					t.Fatalf("open db: %v", err)
				}
				defer func() { _ = d.Close() }()
				mgr := NewCollectionManager(d)
				defer func() { _ = mgr.Close() }()
				meta := makeColMeta("col_"+tc.name, tc.omitPK)
				if _, err := mgr.CreateCollection(meta); err != nil {
					t.Fatalf("CreateCollection: %v", err)
				}
				col, err := mgr.OpenCollection(meta.Name)
				if err != nil {
					t.Fatalf("OpenCollection: %v", err)
				}
				opts := tc.opts
				opts.Workers = workers
				res, err := col.IngestFiles(context.Background(), []string{tc.path}, opts)
				if err != nil {
					t.Fatalf("IngestFiles(workers=%d): %v", workers, err)
				}
				return res, scanAll(t, col)
			}

			res1, rows1 := runOne(1)
			res4, rows4 := runOne(4)
			if res1.FilesProcessed != 1 || res4.FilesProcessed != 1 {
				t.Fatalf("FilesProcessed w1=%d w4=%d want 1", res1.FilesProcessed, res4.FilesProcessed)
			}
			if res1.RowsInserted != nRows || res4.RowsInserted != nRows {
				t.Fatalf("RowsInserted w1=%d w4=%d want %d", res1.RowsInserted, res4.RowsInserted, nRows)
			}
			if res1.BytesRead <= 0 || res1.BytesRead != res4.BytesRead {
				t.Fatalf("BytesRead mismatch w1=%d w4=%d", res1.BytesRead, res4.BytesRead)
			}
			if !reflect.DeepEqual(rows1, rows4) {
				t.Fatalf("Workers=1 vs Workers=4 row parity mismatch (len w1=%d w4=%d)", len(rows1), len(rows4))
			}
		})
	}
}

func TestIngestFiles_ParallelLineChunkedErrorsEdgeCasesAndRowSchema(t *testing.T) {
	prevChunk := ingestLineChunkBytesOverride.Swap(256)
	defer ingestLineChunkBytesOverride.Store(prevChunk)

	dataDir := t.TempDir()

	// 1. Empty file and header-only TSV file.
	emptyPath := filepath.Join(dataDir, "empty.ndjson")
	headerOnlyPath := filepath.Join(dataDir, "hdr_only.tsv")
	ingestFilesWritePlain(t, emptyPath, "")
	ingestFilesWritePlain(t, headerOnlyPath, "a\tb\tc\n")

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "edge_docs", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	resEmpty, err := col.IngestFiles(context.Background(), []string{emptyPath}, IngestFilesOptions{Workers: 4})
	if err != nil || resEmpty.FilesProcessed != 1 || resEmpty.RowsInserted != 0 {
		t.Fatalf("empty file: res=%+v err=%v", resEmpty, err)
	}
	resHdr, err := col.IngestFiles(context.Background(), []string{headerOnlyPath}, IngestFilesOptions{Workers: 4, TSVHasHeader: true})
	if err != nil || resHdr.FilesProcessed != 1 || resHdr.RowsInserted != 0 {
		t.Fatalf("header-only file: res=%+v err=%v", resHdr, err)
	}

	// 2. Malformed line in later chunk under ON_ERROR=stop vs ON_ERROR=ignore.
	var badBuf strings.Builder
	for i := 0; i < 40; i++ {
		if i == 25 {
			badBuf.WriteString("{malformed json line\n")
			continue
		}
		fmt.Fprintf(&badBuf, "{\"_id\":\"r_%03d\",\"v\":%d}\n", i, i)
	}
	badPath := filepath.Join(dataDir, "bad_chunk.ndjson")
	ingestFilesWritePlain(t, badPath, badBuf.String())

	colStop := ingestFilesCreateCollection(t, mgr, "chunk_stop", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	resStop, err := colStop.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Workers: 4,
		OnError: IngestFilesOnErrorStop,
	})
	if err == nil {
		t.Fatal("expected error under ON_ERROR=stop in chunked mode, got nil")
	}
	if !strings.Contains(err.Error(), ":26:") {
		t.Fatalf("expected accurate line number :26: in error, got: %v", err)
	}
	if resStop.FilesProcessed != 0 {
		t.Fatalf("failed file should not increment FilesProcessed, got %d", resStop.FilesProcessed)
	}
	if resStop.BytesRead <= 0 {
		t.Fatalf("expected BytesRead > 0 when chunked feeder stops/cancels on error, got %d", resStop.BytesRead)
	}

	colIgn := ingestFilesCreateCollection(t, mgr, "chunk_ign", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	beforeChunks := ingestLineTestChunksDispatched.Load()
	beforeCarries := ingestLineTestCarrySplits.Load()
	resIgn, err := colIgn.IngestFiles(context.Background(), []string{badPath}, IngestFilesOptions{
		Workers: 4,
		OnError: IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("ON_ERROR=ignore failed: %v", err)
	}
	if chunks := ingestLineTestChunksDispatched.Load() - beforeChunks; chunks < 3 {
		t.Fatalf("expected multi-chunk splitting with 256B override, got %d chunks", chunks)
	}
	if carries := ingestLineTestCarrySplits.Load() - beforeCarries; carries < 1 {
		t.Fatalf("expected cross-chunk line carry splits with 256B override, got %d carries", carries)
	}
	if resIgn.FilesProcessed != 1 || resIgn.RowsInserted != 39 || resIgn.RowsSkipped != 1 {
		t.Fatalf("got %+v, want files=1 inserted=39 skipped=1", resIgn)
	}

	// 3. MaxLineBytes enforcement across chunk carry boundary.
	longPath := filepath.Join(dataDir, "long.ndjson")
	ingestFilesWritePlain(t, longPath, "{\"_id\":\"ok\",\"v\":1}\n{\"_id\":\"too_long\",\"pad\":\""+strings.Repeat("x", 600)+"\"}\n")
	colLong := ingestFilesCreateCollection(t, mgr, "chunk_long", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	if _, err := colLong.IngestFiles(context.Background(), []string{longPath}, IngestFilesOptions{
		Workers:      4,
		MaxLineBytes: 200,
	}); err == nil || !strings.Contains(err.Error(), "line exceeds max length") {
		t.Fatalf("expected line exceeds max length error, got: %v", err)
	}

	// 4. Single-file RowSchema TSV with Workers=4 and direct TD1D bootstrap + streaming.
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "name", Type: RowColString},
			{Name: "score", Type: RowColFloat64, Nullable: true},
		},
		OrderedPrimaryKeyIDs: true,
	}
	rowOpts, err := CollectionOptionsForEngine(EngineRow, EnginePresetConfig{RowSchema: schema})
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	colRow := ingestFilesCreateCollection(t, mgr, "chunk_row_schema", rowOpts)
	var rowTSV strings.Builder
	rowTSV.WriteString("id\tname\tscore\n")
	for i := 0; i < 250; i++ {
		if i%10 == 0 {
			fmt.Fprintf(&rowTSV, "%d\tuser_%d\t\\N\n", i, i)
		} else {
			fmt.Fprintf(&rowTSV, "%d\tuser_%d\t%.1f\n", i, i, float64(i)*0.5)
		}
	}
	rowTSVPath := filepath.Join(dataDir, "row_schema.tsv")
	ingestFilesWritePlain(t, rowTSVPath, rowTSV.String())
	resRow, err := colRow.IngestFiles(context.Background(), []string{rowTSVPath}, IngestFilesOptions{
		Format:       IngestFilesFormatTSV,
		TSVHasHeader: true,
		Workers:      4,
		BatchSize:    40,
	})
	if err != nil {
		t.Fatalf("RowSchema chunked TSV: %v", err)
	}
	if resRow.FilesProcessed != 1 || resRow.RowsInserted != 250 {
		t.Fatalf("RowSchema chunked TSV got %+v, want files=1 rows=250", resRow)
	}
}

func BenchmarkIngestFiles_SingleFileWide64Col(b *testing.B) {
	const (
		numCols = 64
		numRows = 50_000
	)
	colDefs := make([]ColumnStoreColumn, numCols)
	colNames := make([]string, numCols)
	for c := 0; c < numCols; c++ {
		name := fmt.Sprintf("c%02d", c)
		colNames[c] = name
		switch c % 4 {
		case 0:
			colDefs[c] = ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart}
		case 1:
			colDefs[c] = ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart}
		case 2:
			colDefs[c] = ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueUint16, Owner: TypedStorageOwnerColumnPart}
		default:
			colDefs[c] = ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart}
		}
	}

	dataDir := b.TempDir()
	var tsvBuf strings.Builder
	tsvBuf.WriteString(strings.Join(colNames, "\t"))
	tsvBuf.WriteByte('\n')
	var jsonBuf strings.Builder
	for r := 0; r < numRows; r++ {
		jsonBuf.WriteByte('{')
		for c := 0; c < numCols; c++ {
			if c > 0 {
				tsvBuf.WriteByte('\t')
				jsonBuf.WriteByte(',')
			}
			switch c % 4 {
			case 0:
				v := int64(r*31 + c*7)
				fmt.Fprintf(&tsvBuf, "%d", v)
				fmt.Fprintf(&jsonBuf, "\"%s\":%d", colNames[c], v)
			case 1:
				v := int32((r*17 + c) % 100000)
				fmt.Fprintf(&tsvBuf, "%d", v)
				fmt.Fprintf(&jsonBuf, "\"%s\":%d", colNames[c], v)
			case 2:
				v := uint16((r + c*13) % 60000)
				fmt.Fprintf(&tsvBuf, "%d", v)
				fmt.Fprintf(&jsonBuf, "\"%s\":%d", colNames[c], v)
			default:
				s := fmt.Sprintf("val_%02d_%04d", c, r%2048)
				tsvBuf.WriteString(s)
				fmt.Fprintf(&jsonBuf, "\"%s\":\"%s\"", colNames[c], s)
			}
		}
		tsvBuf.WriteByte('\n')
		jsonBuf.WriteString("}\n")
	}
	tsvPath := filepath.Join(dataDir, "wide64.tsv")
	tsvGzPath := filepath.Join(dataDir, "wide64.tsv.gz")
	jsonPath := filepath.Join(dataDir, "wide64.jsonl")
	if err := os.WriteFile(tsvPath, []byte(tsvBuf.String()), 0o644); err != nil {
		b.Fatalf("write tsv: %v", err)
	}
	if err := os.WriteFile(jsonPath, []byte(jsonBuf.String()), 0o644); err != nil {
		b.Fatalf("write jsonl: %v", err)
	}
	{
		var gzBytes bytes.Buffer
		gz := gzip.NewWriter(&gzBytes)
		if _, err := gz.Write([]byte(tsvBuf.String())); err != nil {
			b.Fatalf("gzip write: %v", err)
		}
		if err := gz.Close(); err != nil {
			b.Fatalf("gzip close: %v", err)
		}
		if err := os.WriteFile(tsvGzPath, gzBytes.Bytes(), 0o644); err != nil {
			b.Fatalf("write tsv.gz: %v", err)
		}
	}

	workerCounts := []int{1}
	if maxP := runtime.GOMAXPROCS(0); maxP > 1 {
		workerCounts = append(workerCounts, maxP)
	}
	formats := []struct {
		name string
		path string
		opts IngestFilesOptions
	}{
		{name: "tsv", path: tsvPath, opts: IngestFilesOptions{Format: IngestFilesFormatTSV, TSVHasHeader: true, BatchSize: 16_384}},
		{name: "tsv_gz", path: tsvGzPath, opts: IngestFilesOptions{Format: IngestFilesFormatTSV, TSVHasHeader: true, BatchSize: 16_384}},
		{name: "jsonl", path: jsonPath, opts: IngestFilesOptions{Format: IngestFilesFormatJSONL, BatchSize: 16_384}},
	}

	for _, fm := range formats {
		for _, w := range workerCounts {
			b.Run(fmt.Sprintf("%s/workers=%d", fm.name, w), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					dbDir := b.TempDir()
					if err := backenddb.SaveFormatConfig(dbDir, backenddb.FormatConfig{
						RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
					}); err != nil {
						b.Fatalf("SaveFormatConfig: %v", err)
					}
					d, err := backenddb.Open(backenddb.Options{Dir: dbDir, Durability: backenddb.DurabilityDurable, DisableBackgroundPrune: true})
					if err != nil {
						b.Fatalf("open db: %v", err)
					}
					mgr := NewCollectionManager(d)
					if _, err := mgr.CreateCollection(&CollectionMeta{
						Name: "wide64",
						Options: CollectionOptions{
							DocumentFormat: DocumentFormatJSON,
							PrimaryLayout:  PrimaryLayoutColumnShredded,
							ColumnStore: &ColumnStoreConfig{
								Enabled:                 true,
								OmitPrimaryKeyIndex:     true,
								RetainedPayload:         ColumnRetainedPayloadNonColumn,
								RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
								AssetManager:            &ColumnAssetManagerConfig{Namespace: "wide64"},
								Columns:                 colDefs,
							},
						},
					}); err != nil {
						b.Fatalf("CreateCollection: %v", err)
					}
					col, err := mgr.OpenCollection("wide64")
					if err != nil {
						b.Fatalf("OpenCollection: %v", err)
					}
					opts := fm.opts
					opts.Workers = w
					b.StartTimer()
					res, err := col.IngestFiles(context.Background(), []string{fm.path}, opts)
					b.StopTimer()
					if err != nil {
						b.Fatalf("IngestFiles: %v", err)
					}
					if res.RowsInserted != numRows {
						b.Fatalf("RowsInserted=%d want %d", res.RowsInserted, numRows)
					}
					_ = mgr.Close()
					_ = d.Close()
				}
				b.ReportMetric(float64(numRows), "rows/op")
			})
		}
	}
}

func TestIngestFiles_TSVInvalidUTF8Parity(t *testing.T) {
	// Exercise invalid UTF-8 inputs (both raw invalid bytes and TSV octal escape \377)
	// and verify direct-declared TSV decoding (decodeTSVDeclaredOnly and
	// encodeTSVDocumentAndDeclared) matches appendIngestJSONStringBytes + JSON
	// decoding byte-for-byte.
	type caseSpec struct {
		name      string
		tsvLine   []byte
		rawField  []byte
		wantValid bool
	}
	cases := []caseSpec{
		{
			name:      "octal_377_escape",
			tsvLine:   []byte("id-1\tprefix\\377suffix"),
			rawField:  []byte("prefix\xffsuffix"),
			wantValid: false,
		},
		{
			name:      "consecutive_invalid_bytes",
			tsvLine:   []byte("id-2\ta\xff\xfeb"),
			rawField:  []byte("a\xff\xfeb"),
			wantValid: false,
		},
		{
			name:      "truncated_multibyte_and_valid_utf8",
			tsvLine:   []byte("id-3\tcaf\xc3\xa9-\xc3"),
			rawField:  []byte("caf\xc3\xa9-\xc3"),
			wantValid: false,
		},
		{
			name:      "literal_fffd_and_ascii",
			tsvLine:   []byte("id-4\tok-\xef\xbf\xbd-end"),
			rawField:  []byte("ok-\xef\xbf\xbd-end"),
			wantValid: true,
		},
	}

	// 0. Invalid UTF-8 TSV header disables direct declared decoding; valid UTF-8
	// (including valid U+FFFD) keeps direct declared decoding enabled.
	hdrMeta := CollectionMeta{
		Name: "tsv_utf8_hdr",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "val", Path: "val", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}
	if badHdrPlan := buildIngestTSVPlan([]string{"_id", "val", "bad\xffhdr"}, hdrMeta); badHdrPlan.canDirectDecodeDeclared {
		t.Fatalf("expected invalid UTF-8 TSV header to disable canDirectDecodeDeclared")
	}
	if validFFFDPlan := buildIngestTSVPlan([]string{"_id", "val", "ok\uFFFDhdr"}, hdrMeta); !validFFFDPlan.canDirectDecodeDeclared {
		t.Fatalf("expected valid UTF-8 U+FFFD TSV header to keep canDirectDecodeDeclared=true")
	}

	// 1. Direct unit parity against appendIngestJSONStringBytes + json.Unmarshal
	// for both normalizeIngestTSVUTF8Bytes and decodeTSVDeclaredOnly / encodeTSVDocumentAndDeclared.
	meta := CollectionMeta{
		Name: "tsv_utf8",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "val", Path: "val", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}
	plan := buildIngestTSVPlan([]string{"_id", "val"}, meta)
	if !plan.canDirectDecodeDeclared {
		t.Fatalf("expected plan.canDirectDecodeDeclared=true")
	}
	ws := &ingestWorkerState{}
	interner := ws.getDeclaredStringInterner()
	var scratch []byte
	wantByID := make(map[string]string, len(cases))
	for _, tc := range cases {
		jsonEncoded := appendIngestJSONStringBytes(nil, tc.rawField)
		var wantStr string
		if err := json.Unmarshal(jsonEncoded, &wantStr); err != nil {
			t.Fatalf("%s: json.Unmarshal(%q): %v", tc.name, string(jsonEncoded), err)
		}
		if !utf8.ValidString(wantStr) {
			t.Fatalf("%s: reference decoded string is not valid UTF-8: %x", tc.name, wantStr)
		}
		norm, nextScratch := normalizeIngestTSVUTF8Bytes(scratch, tc.rawField)
		scratch = nextScratch
		if string(norm) != wantStr {
			t.Fatalf("%s: normalizeIngestTSVUTF8Bytes=%x want %x", tc.name, norm, wantStr)
		}

		var unesc []byte
		fields := splitIngestTSVLineBoundedInto(nil, &unesc, tc.tsvLine, 2)
		if len(fields) != 2 {
			t.Fatalf("%s: split len=%d want 2", tc.name, len(fields))
		}
		dstOnly := make([]columnDeclaredValue, 1)
		idOnly, err := ws.decodeTSVDeclaredOnly(plan, fields, dstOnly, interner)
		if err != nil {
			t.Fatalf("%s: decodeTSVDeclaredOnly: %v", tc.name, err)
		}
		if dstOnly[0].String != wantStr {
			t.Fatalf("%s: decodeTSVDeclaredOnly=%x want %x", tc.name, dstOnly[0].String, wantStr)
		}
		dstBoth := make([]columnDeclaredValue, 1)
		idBoth, docBoth, err := ws.encodeTSVDocumentAndDeclared(plan, fields, dstBoth, interner)
		if err != nil {
			t.Fatalf("%s: encodeTSVDocumentAndDeclared: %v", tc.name, err)
		}
		if string(idOnly) != string(idBoth) {
			t.Fatalf("%s: id mismatch %q vs %q", tc.name, idOnly, idBoth)
		}
		if dstBoth[0].String != wantStr {
			t.Fatalf("%s: encodeTSVDocumentAndDeclared=%x want %x", tc.name, dstBoth[0].String, wantStr)
		}
		var docMap map[string]string
		if err := json.Unmarshal(docBoth, &docMap); err != nil {
			t.Fatalf("%s: json.Unmarshal docBoth: %v", tc.name, err)
		}
		if docMap["val"] != wantStr {
			t.Fatalf("%s: JSON doc val=%x want %x", tc.name, docMap["val"], wantStr)
		}
		wantByID[string(idBoth)] = wantStr
	}

	// 2. End-to-end IngestFiles parity on a ColumnStore collection across 1 and 4 workers.
	tsvPath := filepath.Join(t.TempDir(), "invalid_utf8.tsv")
	var fileBuf bytes.Buffer
	fileBuf.WriteString("_id\tval\n")
	for _, tc := range cases {
		fileBuf.Write(tc.tsvLine)
		fileBuf.WriteByte('\n')
	}
	if err := os.WriteFile(tsvPath, fileBuf.Bytes(), 0o600); err != nil {
		t.Fatalf("write tsv: %v", err)
	}

	prevChunk := ingestLineChunkBytesOverride.Swap(32)
	defer ingestLineChunkBytesOverride.Store(prevChunk)

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			dir := t.TempDir()
			if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
				RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
			}); err != nil {
				t.Fatalf("SaveFormatConfig: %v", err)
			}
			db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() { _ = db.Close() }()
			mgr := NewCollectionManager(db)
			defer func() { _ = mgr.Close() }()
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "tsv_utf8",
				Options: CollectionOptions{
					DocumentFormat: DocumentFormatJSON,
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:                 true,
						RetainedPayload:         ColumnRetainedPayloadNonColumn,
						RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
						AssetManager:            &ColumnAssetManagerConfig{Namespace: "tsv_utf8"},
						Columns: []ColumnStoreColumn{
							{Name: "_id", Path: "_id", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
							{Name: "val", Path: "val", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
						},
					},
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("tsv_utf8")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			res, err := col.IngestFiles(context.Background(), []string{tsvPath}, IngestFilesOptions{
				Format:       IngestFilesFormatTSV,
				TSVHasHeader: true,
				Workers:      workers,
				BatchSize:    2,
			})
			if err != nil {
				t.Fatalf("IngestFiles: %v", err)
			}
			if res.RowsInserted != int64(len(cases)) {
				t.Fatalf("RowsInserted=%d want %d", res.RowsInserted, len(cases))
			}

			readProjectedString := func(col ProjectedColumnSlice, r int) string {
				if len(col.Dict) > 0 {
					return col.Dict[col.DictCodes[r]]
				}
				if len(col.DictBytes) > 0 {
					return string(col.DictBytes[col.DictCodes[r]])
				}
				return col.Strings[r]
			}
			gotByID := make(map[string]string, len(cases))
			_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"_id", "val"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
				for r := 0; r < batch.Rows; r++ {
					idStr := readProjectedString(batch.Columns[0], r)
					valStr := readProjectedString(batch.Columns[1], r)
					gotByID[idStr] = valStr
				}
				return nil
			})
			if err != nil {
				t.Fatalf("ScanProjectedColumnsParallel: %v", err)
			}
			if len(gotByID) != len(wantByID) {
				t.Fatalf("scanned %d rows want %d", len(gotByID), len(wantByID))
			}
			for id, want := range wantByID {
				got, ok := gotByID[id]
				if !ok {
					t.Fatalf("missing row %q", id)
				}
				if got != want {
					t.Fatalf("row %q projected val=%x want %x", id, got, want)
				}
				rawDoc, err := col.Get([]byte(id))
				if err != nil {
					t.Fatalf("Get(%q): %v", id, err)
				}
				var m map[string]string
				if err := json.Unmarshal(rawDoc, &m); err != nil {
					t.Fatalf("Unmarshal Get(%q): %v", id, err)
				}
				if m["val"] != want {
					t.Fatalf("row %q Get val=%x want %x", id, m["val"], want)
				}
			}
		})
	}
}

func TestIngestFiles_MalformedFirstTSVThenJSONLBatchMode(t *testing.T) {
	// 1. Direct omitJSON=true worker-state check: when WAL/change-stream are disabled
	// and the first TSV record fails under OnError=ignore, tentative batchOmittedDocs /
	// batchHasDeclared flags must be cleared so a subsequent JSONL appendDoc succeeds.
	{
		meta := CollectionMeta{
			Name: "tsv_omit_reset",
			Options: CollectionOptions{
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutColumnShredded,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
						{Name: "v", Path: "v", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					},
				},
			},
		}
		plan := buildIngestTSVPlan([]string{"k", "v"}, meta)
		if !plan.canDirectDecodeDeclared || !plan.allProjectedDeclared {
			t.Fatalf("expected all-declared direct TSV plan")
		}
		var skipped atomic.Int64
		var ineligible atomic.Bool
		ws := &ingestWorkerState{
			docFormat:          DocumentFormatJSON,
			canPrebuildColumn:  true,
			preparedIneligible: &ineligible,
			opts: IngestFilesOptions{
				BatchSize:        100,
				TargetBatchBytes: 1 << 20,
				OnError:          IngestFilesOnErrorIgnore,
			},
			rowsSkipped: &skipped,
		}
		defer ws.cleanup()
		_, useDirect, allDecl, omitJSON := ws.tsvColumnPrebuildFlags(plan)
		if !useDirect || !allDecl || !omitJSON {
			t.Fatalf("expected omitJSON=true when col/WAL is nil, got useDirect=%v allDecl=%v omitJSON=%v", useDirect, allDecl, omitJSON)
		}
		if err := ws.processTSVDataLine(context.Background(), "bad.tsv", 2, []byte("not_an_int\tbad_row"), []string{"k", "v"}, plan, 3); err != nil {
			t.Fatalf("processTSVDataLine malformed row: %v", err)
		}
		if skipped.Load() != 1 {
			t.Fatalf("expected 1 skipped row, got %d", skipped.Load())
		}
		if ws.batchOmittedDocs || ws.batchHasDeclared || ws.batchTrustedJSON || ws.batchAllDeclared {
			t.Fatalf("stale TSV batch mode flags after failed first row: omitted=%v hasDecl=%v trusted=%v allDecl=%v",
				ws.batchOmittedDocs, ws.batchHasDeclared, ws.batchTrustedJSON, ws.batchAllDeclared)
		}
		// Even if stale flags were somehow left on an empty batch, appendDoc must reset them.
		ws.batchOmittedDocs = true
		ws.batchHasDeclared = true
		if err := ws.appendDoc(context.Background(), []byte("j1"), []byte(`{"_id":"j1","k":42,"v":"ok1"}`)); err != nil {
			t.Fatalf("appendDoc after failed TSV row: %v", err)
		}
		if ws.batchOmittedDocs || ws.batchHasDeclared {
			t.Fatalf("appendDoc did not clear stale mode flags on empty batch")
		}
	}

	// 2. End-to-end IngestFiles with Workers=1, OnError=ignore: malformed first
	// all-declared TSV file followed by a valid JSONL file on a ColumnStore collection.
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()
	mgr := NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "tsv_then_jsonl",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				AssetManager:            &ColumnAssetManagerConfig{Namespace: "tsv_then_jsonl"},
				Columns: []ColumnStoreColumn{
					{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "v", Path: "v", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("tsv_then_jsonl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	dataDir := t.TempDir()
	badTSV := filepath.Join(dataDir, "01_bad.tsv")
	goodJSONL := filepath.Join(dataDir, "02_good.jsonl")
	ingestFilesWritePlain(t, badTSV, "k\tv\nnot_an_int\tbad_row\n")
	ingestFilesWritePlain(t, goodJSONL, "{\"_id\":\"j1\",\"k\":42,\"v\":\"ok1\"}\n{\"_id\":\"j2\",\"k\":99,\"v\":\"ok2\"}\n")

	res, err := col.IngestFiles(context.Background(), []string{badTSV, goodJSONL}, IngestFilesOptions{
		Workers:      1,
		TSVHasHeader: true,
		OnError:      IngestFilesOnErrorIgnore,
	})
	if err != nil {
		t.Fatalf("IngestFiles(badTSV, goodJSONL): %v", err)
	}
	if res.RowsSkipped != 1 || res.RowsInserted != 2 || res.FilesProcessed != 2 {
		t.Fatalf("unexpected result: %+v (want skipped=1 inserted=2 files=2)", res)
	}
	doc1, err := col.Get([]byte("j1"))
	if err != nil || !strings.Contains(string(doc1), `"ok1"`) {
		t.Fatalf("Get(j1)=%q err=%v", string(doc1), err)
	}
}

func TestIngestFiles_RejectedTSVRowRetainsNoDictStrings(t *testing.T) {
	// Under OnError=ignore, a TSV row that has valid string columns before a
	// failing numeric column must not leak those strings into the worker interner.
	meta := CollectionMeta{
		Name: "tsv_reject_dict",
		Options: CollectionOptions{
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "s1", Path: "s1", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "s2", Path: "s2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					{Name: "n", Path: "n", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}
	plan := buildIngestTSVPlan([]string{"s1", "s2", "n"}, meta)
	if !plan.canDirectDecodeDeclared {
		t.Fatalf("expected canDirectDecodeDeclared=true")
	}

	ws := &ingestWorkerState{}
	defer ws.cleanup()
	interner := ws.getDeclaredStringInterner()
	var unesc []byte
	for i := 0; i < 100; i++ {
		line := []byte(fmt.Sprintf("unique_str_a_%04d\tunique_str_b_%04d\tnot_a_number", i, i))
		fields := splitIngestTSVLineBoundedInto(nil, &unesc, line, 3)
		dst := make([]columnDeclaredValue, 3)
		if _, err := ws.decodeTSVDeclaredOnly(plan, fields, dst, interner); err == nil {
			t.Fatalf("row %d: expected decodeTSVDeclaredOnly error", i)
		}
		if _, _, err := ws.encodeTSVDocumentAndDeclared(plan, fields, dst, interner); err == nil {
			t.Fatalf("row %d: expected encodeTSVDocumentAndDeclared error", i)
		}
	}
	if len(interner.lookup) != 0 {
		t.Fatalf("expected 0 interned strings after rejected rows, got %d", len(interner.lookup))
	}
}

func TestIngestFiles_GlobalByteBudgetAndStandalonePreparedBufs(t *testing.T) {
	// 1. Verify PrepareInsertBatchOwned path allocates standalone non-aliased buffers.
	wsOwned := &ingestWorkerState{
		canTryPrepared:     true,
		docFormat:          DocumentFormatJSON,
		preparedIneligible: &atomic.Bool{},
	}
	if !wsOwned.useStandaloneOwnedBufs() {
		t.Fatalf("expected useStandaloneOwnedBufs=true for JSON prepared-insert worker")
	}
	id1 := wsOwned.cloneIDBytes([]byte("id-alpha"))
	id2 := wsOwned.cloneIDBytes([]byte("id-beta"))
	if cap(id1) != len(id1) || cap(id2) != len(id2) {
		t.Fatalf("expected standalone exact-cap ID buffers, got cap(id1)=%d len=%d cap(id2)=%d len=%d", cap(id1), len(id1), cap(id2), len(id2))
	}
	doc1 := wsOwned.cloneDocBytes([]byte(`{"a":1}`))
	doc2 := wsOwned.cloneDocBytes([]byte(`{"a":2}`))
	if cap(doc1) != len(doc1) || cap(doc2) != len(doc2) {
		t.Fatalf("expected standalone exact-cap doc buffers, got cap(doc1)=%d len=%d cap(doc2)=%d len=%d", cap(doc1), len(doc1), cap(doc2), len(doc2))
	}
	if len(wsOwned.idArena) != 0 || len(wsOwned.docArena) != 0 {
		t.Fatalf("expected arenas unused when useStandaloneOwnedBufs=true")
	}

	// 2. Verify high Workers (16) with a tight ingest-wide byte budget completes
	// without deadlock and keeps accounted peak bytes bounded.
	prevChunk := ingestLineChunkBytesOverride.Swap(512)
	defer ingestLineChunkBytesOverride.Store(prevChunk)
	prevBudget := ingestByteBudgetOverride.Swap(4096)
	defer ingestByteBudgetOverride.Store(prevBudget)

	const nRows = 400
	var sb strings.Builder
	for i := 0; i < nRows; i++ {
		fmt.Fprintf(&sb, "{\"_id\":\"b_%04d\",\"payload\":\"%s\"}\n", i, strings.Repeat("x", 96))
	}
	path := filepath.Join(t.TempDir(), "budget.ndjson")
	ingestFilesWritePlain(t, path, sb.String())

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "budget_docs", CollectionOptions{DocumentFormat: DocumentFormatJSON})
	res, err := col.IngestFiles(context.Background(), []string{path}, IngestFilesOptions{
		Workers:          16,
		BatchSize:        200,
		TargetBatchBytes: 64 << 10,
	})
	if err != nil {
		t.Fatalf("IngestFiles with tight global byte budget failed: %v", err)
	}
	if res.RowsInserted != nRows || res.FilesProcessed != 1 {
		t.Fatalf("unexpected result: %+v want rows=%d files=1", res, nRows)
	}
	if peak := ingestByteBudgetTestPeakBytes.Load(); peak <= 0 || peak > 4096 {
		t.Fatalf("expected peak accounted budget bytes in (0, 4096], got %d", peak)
	}
}

func TestIngestFiles_OversizedRowFlushesPendingCommitNoDeadlock(t *testing.T) {
	// Regression test (Codex P2): with Workers=2, DisablePreparedInsert=true, and
	// a small ingest byte budget, worker 1 can leave a small batch in committer's
	// pendingRawDocs while worker 2 waits in ingestByteBudget.acquire for an
	// oversized row (> budget). The flushHint signal must wake the committer to
	// flush pendingRawDocs so worker 2 never deadlocks.
	prevBudget := ingestByteBudgetOverride.Swap(512)
	defer ingestByteBudgetOverride.Store(prevBudget)

	dataDir := t.TempDir()
	smallPath := filepath.Join(dataDir, "01_small.ndjson")
	bigPath := filepath.Join(dataDir, "02_big.ndjson")

	ingestFilesWritePlain(t, smallPath, "{\"_id\":\"s1\",\"v\":\"tiny\"}\n{\"_id\":\"s2\",\"v\":\"tiny2\"}\n")
	bigPayload := strings.Repeat("Z", 1536)
	ingestFilesWritePlain(t, bigPath, fmt.Sprintf("{\"_id\":\"big1\",\"payload\":\"%s\"}\n{\"_id\":\"big2\",\"payload\":\"%s\"}\n", bigPayload, bigPayload))

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "oversized_budget_docs", CollectionOptions{DocumentFormat: DocumentFormatJSON})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	res, err := col.IngestFiles(ctx, []string{smallPath, bigPath}, IngestFilesOptions{
		Workers:               2,
		DisablePreparedInsert: true,
		BatchSize:             100,
		TargetBatchBytes:      64 << 10,
		MaxLineBytes:          1 << 20,
	})
	if err != nil {
		t.Fatalf("IngestFiles oversized row with tight budget failed: %v", err)
	}
	if res.FilesProcessed != 2 || res.RowsInserted != 4 {
		t.Fatalf("unexpected result: %+v want files=2 rows=4", res)
	}
	for _, id := range []string{"s1", "s2", "big1", "big2"} {
		doc, err := col.Get([]byte(id))
		if err != nil || len(doc) == 0 {
			t.Fatalf("Get(%q): len=%d err=%v", id, len(doc), err)
		}
	}
}

func TestIngestFiles_DeclaredValueSlabChargedToBudget(t *testing.T) {
	// Verify appendParquetDoc charges columnDeclaredValue slab size against both
	// w.batchBytes and ingestByteBudget so wide schemas flush well before BatchSize.
	const numCols = 64
	slabRowBytes := int64(numCols) * int64(unsafe.Sizeof(columnDeclaredValue{}))
	budget := newIngestByteBudget(slabRowBytes * 10)
	commitCh := make(chan ingestCommitBatch, 16)
	var ineligible atomic.Bool
	ws := &ingestWorkerState{
		docFormat:          DocumentFormatJSON,
		canPrebuildColumn:  false,
		preparedIneligible: &ineligible,
		opts: IngestFilesOptions{
			BatchSize:        10_000,
			TargetBatchBytes: slabRowBytes * 3,
		},
		commitCh: commitCh,
		budget:   budget,
	}
	defer ws.cleanup()

	// Append 4 tiny-JSON declared rows (32 B each): without slab charging, 4*32 B
	// would never hit TargetBatchBytes (= 3 * 64 * sizeof(columnDeclaredValue)).
	// With slab charging, row 3 triggers flush immediately.
	for i := 0; i < 4; i++ {
		vals := make([]columnDeclaredValue, numCols)
		if err := ws.appendParquetDoc(
			context.Background(),
			[]byte(fmt.Sprintf("r%d", i)),
			[]byte(`{"a":1}`),
			columnDeclaredRow{Values: vals},
			true,
			16,
		); err != nil {
			t.Fatalf("appendParquetDoc row %d: %v", i, err)
		}
	}
	if len(commitCh) != 1 {
		t.Fatalf("expected 1 flushed batch triggered by declared-value slab bytes, got %d (remaining rows=%d batchBytes=%d)", len(commitCh), len(ws.ids), ws.batchBytes)
	}
	b := <-commitCh
	if len(b.ids) != 3 {
		t.Fatalf("expected flush at 3 rows (3*slabRowBytes >= TargetBatchBytes), got %d rows", len(b.ids))
	}
	if b.budgetBytes < 3*slabRowBytes {
		t.Fatalf("expected budgetBytes >= %d, got %d", 3*slabRowBytes, b.budgetBytes)
	}
	budget.release(b.budgetBytes)
}
