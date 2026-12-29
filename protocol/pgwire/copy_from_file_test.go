package pgwire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tree-db/compress/gzip"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	tdbsql "treedb.dev/sql"
)

func ingestFilesWriteGzipPG(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write([]byte(content)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func ingestFilesPGSimpleQuery(t *testing.T, c *pgClient, sqlStr string) (tag string, rows [][]string, errCode string) {
	t.Helper()
	payload := append([]byte(sqlStr), 0)
	if err := c.writeMsg(msgQuery, payload); err != nil {
		t.Fatalf("write Query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Query: %v", err)
	}
	for {
		typ, body, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respRowDescription:
		case respDataRow:
			nCols := int(body[0])<<8 | int(body[1])
			off := 2
			row := make([]string, nCols)
			for i := 0; i < nCols; i++ {
				l := int(int32(body[off])<<24 | int32(body[off+1])<<16 | int32(body[off+2])<<8 | int32(body[off+3]))
				off += 4
				if l < 0 {
					row[i] = "<NULL>"
				} else {
					row[i] = string(body[off : off+l])
					off += l
				}
			}
			rows = append(rows, row)
		case respCommandComplete:
			tag = strings.TrimRight(string(body), "\x00")
		case respError:
			for i := 0; i < len(body) && body[i] != 0; {
				field := body[i]
				i++
				end := bytes.IndexByte(body[i:], 0)
				if end < 0 {
					break
				}
				val := string(body[i : i+end])
				i += end + 1
				if field == 'C' {
					errCode = val
				}
			}
		case respReadyForQuery:
			return tag, rows, errCode
		}
	}
}

func TestPGWire_CopyFromFile_SecurityAndCommandTag(t *testing.T) {
	baseDir := t.TempDir()
	rootDir := filepath.Join(baseDir, "ingest")
	outsideDir := filepath.Join(baseDir, "outside")
	if err := os.MkdirAll(rootDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}

	var p1, p2 strings.Builder
	for i := 1; i <= 15; i++ {
		fmt.Fprintf(&p1, `{"id":%d,"tag":"a"}`+"\n", i)
		fmt.Fprintf(&p2, `{"id":%d,"tag":"b"}`+"\n", i+15)
	}
	p2.WriteString("malformed-json-line\n")
	ingestFilesWriteGzipPG(t, filepath.Join(rootDir, "part1.json.gz"), p1.String())
	ingestFilesWriteGzipPG(t, filepath.Join(rootDir, "part2.json.gz"), p2.String())
	if err := os.WriteFile(filepath.Join(outsideDir, "secret.json"), []byte(`{"id":999,"tag":"x"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Default server config (AllowCopyFromFile=false) fails closed with 42501.
	envClosed := startTestServer(t, Config{})
	cClosed := dialPG(t, "tcp", envClosed.addr, false)
	defer cClosed.close()

	_, _, code := ingestFilesPGSimpleQuery(t, cClosed, `CREATE TABLE events (id INT PRIMARY KEY, tag TEXT)`)
	if code != "" {
		t.Fatalf("CREATE TABLE failed: %s", code)
	}
	_, _, code = ingestFilesPGSimpleQuery(t, cClosed, fmt.Sprintf(`COPY events FROM '%s' (FORMAT json)`, filepath.Join(rootDir, "part1.json.gz")))
	if code != SQLStateInsufficientPrivilege {
		t.Fatalf("expected SQLSTATE %s when disabled, got %q", SQLStateInsufficientPrivilege, code)
	}

	// 2. Enabled server with CopyFromRoots returns `COPY 30` and rejects ../ traversal with 42501.
	envOpen := startTestServer(t, Config{
		AllowCopyFromFile: true,
		CopyFromRoots:     []string{rootDir},
	})
	cOpen := dialPG(t, "tcp", envOpen.addr, false)
	defer cOpen.close()

	_, _, code = ingestFilesPGSimpleQuery(t, cOpen, `CREATE TABLE events (id INT PRIMARY KEY, tag TEXT)`)
	if code != "" {
		t.Fatalf("CREATE TABLE failed: %s", code)
	}

	glob := filepath.Join(rootDir, "*.json.gz")
	tag, _, code := ingestFilesPGSimpleQuery(t, cOpen, fmt.Sprintf(`COPY events FROM '%s' (FORMAT json, ON_ERROR ignore, WORKERS 4, BATCH_SIZE 10)`, glob))
	if code != "" {
		t.Fatalf("COPY FROM glob failed with SQLSTATE %s", code)
	}
	if tag != "COPY 30" {
		t.Fatalf("command tag = %q, want %q", tag, "COPY 30")
	}

	_, rows, code := ingestFilesPGSimpleQuery(t, cOpen, `SELECT COUNT(*) FROM events`)
	if code != "" {
		t.Fatalf("SELECT COUNT(*) failed: %s", code)
	}
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "30" {
		t.Fatalf("unexpected COUNT(*) rows: %v", rows)
	}

	// Traversal outside rootDir must fail with 42501.
	traversal := filepath.Join(rootDir, "..", "outside", "secret.json")
	_, _, code = ingestFilesPGSimpleQuery(t, cOpen, fmt.Sprintf(`COPY events FROM '%s' (FORMAT json)`, traversal))
	if code != SQLStateInsufficientPrivilege {
		t.Fatalf("expected SQLSTATE %s for ../ traversal, got %q", SQLStateInsufficientPrivilege, code)
	}
}

func TestMapError_CopyPostCompactErrorPreservesCommittedRows(t *testing.T) {
	cases := []struct {
		name        string
		err         error
		wantCode    string
		wantSubstrs []string
	}{
		{
			name: "generic_error",
			err: &tdbsql.CopyPostCompactError{
				Table:         "hits",
				RowsCommitted: 42,
				Err:           errors.New("disk full"),
			},
			wantCode:    SQLStateInternalError,
			wantSubstrs: []string{"committed 42 rows", "hits", "disk full"},
		},
		{
			name: "context_canceled",
			err: &tdbsql.CopyPostCompactError{
				Table:         "hits",
				RowsCommitted: 42,
				Err:           context.Canceled,
			},
			wantCode:    SQLStateQueryCanceled,
			wantSubstrs: []string{"committed 42 rows", "hits", "context canceled"},
		},
		{
			name: "context_deadline_exceeded",
			err: &tdbsql.CopyPostCompactError{
				Table:         "hits",
				RowsCommitted: 42,
				Err:           context.DeadlineExceeded,
			},
			wantCode:    SQLStateQueryCanceled,
			wantSubstrs: []string{"committed 42 rows", "hits", "context deadline exceeded"},
		},
		{
			name: "wrapped_sqlstate_error",
			err: &tdbsql.CopyPostCompactError{
				Table:         "hits",
				RowsCommitted: 42,
				Err:           &tdbsql.SQLStateError{Code: SQLStateFeatureNotSupported, Message: "compaction unsupported"},
			},
			wantCode:    SQLStateFeatureNotSupported,
			wantSubstrs: []string{"committed 42 rows", "hits", "compaction unsupported"},
		},
		{
			name: "joined_with_commit_ambiguous_seal_error",
			err: errors.Join(
				&tdbsql.CopyPostCompactError{
					Table:         "hits",
					RowsCommitted: 42,
					Err:           context.Canceled,
				},
				&collections.CommitAmbiguousError{
					Operation: "COPY",
					Err:       errors.New("fsync failed"),
				},
			),
			wantCode:    SQLStateInternalError,
			wantSubstrs: []string{"committed 42 rows", "context canceled", "fsync failed"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pgErr := MapError(tc.err)
			if pgErr == nil {
				t.Fatalf("MapError returned nil")
			}
			if pgErr.Code != tc.wantCode {
				t.Fatalf("MapError().Code = %q, want %q (msg=%q)", pgErr.Code, tc.wantCode, pgErr.Message)
			}
			for _, sub := range tc.wantSubstrs {
				if !strings.Contains(pgErr.Message, sub) {
					t.Fatalf("MapError().Message = %q, want substring %q", pgErr.Message, sub)
				}
			}
		})
	}
}

func TestPGWire_CopyFromFile_PostCompactErrorSealsLegacyDurableWrite(t *testing.T) {
	dir := t.TempDir()
	db, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("open legacy durable backend db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = db.Close()
	})
	srv := New(mgr, Config{AllowCopyFromFile: true})
	t.Cleanup(func() { _ = srv.Close() })

	// 1. CopyPostCompactError with RowsCommitted > 0 invokes SealLegacyDurableWrite
	//    and preserves the committed row count + 57014 SQLSTATE on cancellation.
	var sealCalls int
	origSeal := sealLegacyDurableWriteForCopyFn
	sealLegacyDurableWriteForCopyFn = func(m *collections.CollectionManager) error {
		sealCalls++
		return origSeal(m)
	}
	t.Cleanup(func() { sealLegacyDurableWriteForCopyFn = origSeal })

	ch := &connHandler{srv: srv}
	mapped := ch.mapCopyFromFileError(&tdbsql.CopyPostCompactError{
		Table:         "hits",
		RowsCommitted: 17,
		Err:           context.Canceled,
	})
	if sealCalls != 1 {
		t.Fatalf("SealLegacyDurableWrite calls = %d, want 1", sealCalls)
	}
	var pgErr *PGError
	if !errors.As(mapped, &pgErr) {
		t.Fatalf("expected *PGError, got %T (%v)", mapped, mapped)
	}
	if pgErr.Code != SQLStateQueryCanceled {
		t.Fatalf("pgErr.Code = %q, want %q", pgErr.Code, SQLStateQueryCanceled)
	}
	if !strings.Contains(pgErr.Message, "committed 17 rows") {
		t.Fatalf("pgErr.Message = %q, want committed row count", pgErr.Message)
	}

	// 2. When SealLegacyDurableWrite fails on a post-COPY compaction error,
	//    the returned error reports SQLSTATE XX000 and preserves BOTH committed rows and seal error.
	sealLegacyDurableWriteForCopyFn = func(m *collections.CollectionManager) error {
		sealCalls++
		return errors.New("injected seal failure")
	}
	mappedSealFail := ch.mapCopyFromFileError(&tdbsql.CopyPostCompactError{
		Table:         "hits",
		RowsCommitted: 17,
		Err:           context.DeadlineExceeded,
	})
	if sealCalls != 2 {
		t.Fatalf("SealLegacyDurableWrite calls = %d, want 2", sealCalls)
	}
	var pgSealErr *PGError
	if !errors.As(mappedSealFail, &pgSealErr) {
		t.Fatalf("expected *PGError, got %T (%v)", mappedSealFail, mappedSealFail)
	}
	if pgSealErr.Code != SQLStateInternalError {
		t.Fatalf("pgSealErr.Code = %q, want %q", pgSealErr.Code, SQLStateInternalError)
	}
	if !strings.Contains(pgSealErr.Message, "committed 17 rows") || !strings.Contains(pgSealErr.Message, "injected seal failure") {
		t.Fatalf("pgSealErr.Message = %q, want both committed count and seal failure", pgSealErr.Message)
	}

	// 3. Zero committed rows or non-CopyPostCompactError must NOT invoke SealLegacyDurableWrite,
	//    and bare RLS sentinels must map to SQLSTATE 42501 (insufficient_privilege).
	_ = ch.mapCopyFromFileError(&tdbsql.CopyPostCompactError{
		Table:         "hits",
		RowsCommitted: 0,
		Err:           context.Canceled,
	})
	mappedRLSDenied := ch.mapCopyFromFileError(collections.ErrRLSDenied)
	mappedRLSMissing := ch.mapCopyFromFileError(collections.ErrRLSMissingPrincipal)
	if sealCalls != 2 {
		t.Fatalf("unexpected SealLegacyDurableWrite call on 0-row / non-post-compact error: calls=%d want 2", sealCalls)
	}
	for name, mappedErr := range map[string]error{
		"ErrRLSDenied":           mappedRLSDenied,
		"ErrRLSMissingPrincipal": mappedRLSMissing,
	} {
		var rlsPG *PGError
		if !errors.As(mappedErr, &rlsPG) {
			t.Fatalf("%s: expected *PGError, got %T (%v)", name, mappedErr, mappedErr)
		}
		if rlsPG.Code != SQLStateInsufficientPrivilege {
			t.Fatalf("%s: pgErr.Code = %q, want %q (msg=%q)", name, rlsPG.Code, SQLStateInsufficientPrivilege, rlsPG.Message)
		}
	}
}

func TestPGWire_CopyFromFile_CompactPreIngestRLSDeniedReturns42501(t *testing.T) {
	dataDir := t.TempDir()
	ndjsonPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndjsonPath, []byte(`{"id":1,"tenant_id":"t1","val":"x"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	db, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityDurable,
		CommandWAL: true,
	})
	if err != nil {
		t.Fatalf("open durable command-wal backend db: %v", err)
	}
	mgr := collections.NewCollectionManager(db)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = db.Close()
	})
	srv := New(mgr, Config{AllowCopyFromFile: true, CopyFromRoots: []string{dataDir}})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		t.Fatalf("Listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
	})

	conn := dialPG(t, "tcp", ln.Addr().String(), false)
	defer conn.close()

	// Declare an ENGINE = column table so the pre-ingest COMPACT RLS gate runs
	// (ColumnStore.Enabled == true) rather than row-store insert RLS.
	_, _, code := ingestFilesPGSimpleQuery(t, conn, `CREATE TABLE rls_copy_wire (id BIGINT NOT NULL, tenant_id TEXT NOT NULL, val TEXT NOT NULL) ENGINE = column ORDER BY (id)`)
	if code != "" {
		t.Fatalf("CREATE TABLE failed: %s", code)
	}
	mgr.SetCollectionRLSPolicy("rls_copy_wire", collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
	})

	// Without an AllowBypass principal, COPY ... (COMPACT true) must fail
	// pre-ingest with SQLSTATE 42501 and commit 0 rows.
	_, _, code = ingestFilesPGSimpleQuery(t, conn, fmt.Sprintf(`COPY rls_copy_wire FROM '%s' (FORMAT ndjson, WORKERS 1, BATCH_SIZE 1, COMPACT true)`, ndjsonPath))
	if code != SQLStateInsufficientPrivilege {
		t.Fatalf("wire ErrorResponse code = %q, want %q", code, SQLStateInsufficientPrivilege)
	}

	// Verify zero rows were ingested before authorization failed.
	mgr.SetCollectionRLSPolicy("rls_copy_wire", collections.RLSPolicy{Enabled: false})
	_, rows, countCode := ingestFilesPGSimpleQuery(t, conn, `SELECT COUNT(*) FROM rls_copy_wire`)
	if countCode != "" {
		t.Fatalf("SELECT COUNT(*) failed: %s", countCode)
	}
	if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "0" {
		t.Fatalf("expected 0 rows ingested after pre-ingest RLS denial, got %v", rows)
	}
}

func TestPGWire_CopyFromFile_HandlersPostCompactFailureSealsAndMapsError(t *testing.T) {
	for _, mode := range []string{"direct_session", "regular_handler"} {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			dataDir := t.TempDir()
			ndPath := filepath.Join(dataDir, "rows.ndjson")
			if err := os.WriteFile(ndPath, []byte(
				`{"grp":1,"id":1,"val":10}`+"\n"+
					`{"grp":2,"id":2,"val":20}`+"\n",
			), 0o600); err != nil {
				t.Fatal(err)
			}

			db, err := backenddb.Open(backenddb.Options{
				Dir:        t.TempDir(),
				Durability: backenddb.DurabilityDurable,
				CommandWAL: true,
			})
			if err != nil {
				t.Fatalf("open durable command-wal backend db: %v", err)
			}
			mgr := collections.NewCollectionManager(db)
			t.Cleanup(func() {
				_ = mgr.Close()
				_ = db.Close()
			})

			srv := New(mgr, Config{
				AllowCopyFromFile: true,
				CopyFromRoots:     []string{dataDir},
			})
			t.Cleanup(func() { _ = srv.Close() })

			// Create a real ENGINE = column table via SQL.
			dsSetup, err := srv.connector.OpenDirectSession()
			if err != nil {
				t.Fatalf("OpenDirectSession(setup): %v", err)
			}
			t.Cleanup(func() { _ = dsSetup.Close() })
			if _, err := dsSetup.ExecDirect(ctx, `CREATE TABLE col_compact (grp BIGINT NOT NULL, id BIGINT NOT NULL, val BIGINT NOT NULL) ENGINE = column ORDER BY (grp, id)`, nil, nil); err != nil {
				t.Fatalf("CREATE TABLE col_compact: %v", err)
			}

			var ch *connHandler
			if mode == "direct_session" {
				ds, err := srv.connector.OpenDirectSession()
				if err != nil {
					t.Fatalf("OpenDirectSession: %v", err)
				}
				t.Cleanup(func() { _ = ds.Close() })
				ch = &connHandler{srv: srv, directSess: ds}
			} else {
				ch = &connHandler{srv: srv}
			}

			copySQL := fmt.Sprintf(`COPY col_compact FROM '%s' (FORMAT ndjson, WORKERS 1, BATCH_SIZE 1, COMPACT true)`, ndPath)

			// 1. Injected post-COPY cancellation -> 1 seal call, SQLSTATE 57014 with committed-row count.
			restoreCompact1 := tdbsql.SetCopyFromFileCompactHookForTest(func(context.Context, *collections.Collection, collections.ColumnStoreCompactOptions) (collections.ColumnStoreCompactStats, error) {
				return collections.ColumnStoreCompactStats{}, context.Canceled
			})
			var sealCalls int
			origSeal := sealLegacyDurableWriteForCopyFn
			sealLegacyDurableWriteForCopyFn = func(m *collections.CollectionManager) error {
				sealCalls++
				return origSeal(m)
			}
			t.Cleanup(func() {
				sealLegacyDurableWriteForCopyFn = origSeal
				restoreCompact1()
			})

			_, err = ch.handleCopyFromFileActive(ctx, copySQL)
			restoreCompact1()
			if err == nil {
				t.Fatalf("%s: expected post-COPY cancellation error, got nil", mode)
			}
			if sealCalls != 1 {
				t.Fatalf("%s: SealLegacyDurableWrite calls = %d, want 1", mode, sealCalls)
			}
			var pgErr *PGError
			if !errors.As(err, &pgErr) {
				t.Fatalf("%s: expected *PGError, got %T (%v)", mode, err, err)
			}
			if pgErr.Code != SQLStateQueryCanceled {
				t.Fatalf("%s: pgErr.Code = %q, want %q (msg=%q)", mode, pgErr.Code, SQLStateQueryCanceled, pgErr.Message)
			}
			if !strings.Contains(pgErr.Message, "committed 2 rows") {
				t.Fatalf("%s: pgErr.Message = %q, want committed row count", mode, pgErr.Message)
			}

			// 2. Injected post-COPY cancellation + seal failure -> 1 more seal call,
			//    SQLSTATE XX000 preserving BOTH committed-row count and seal error.
			restoreCompact2 := tdbsql.SetCopyFromFileCompactHookForTest(func(context.Context, *collections.Collection, collections.ColumnStoreCompactOptions) (collections.ColumnStoreCompactStats, error) {
				return collections.ColumnStoreCompactStats{}, context.DeadlineExceeded
			})
			sealLegacyDurableWriteForCopyFn = func(m *collections.CollectionManager) error {
				sealCalls++
				return errors.New("injected seal failure")
			}
			t.Cleanup(restoreCompact2)

			_, err = ch.handleCopyFromFileActive(ctx, copySQL)
			restoreCompact2()
			if err == nil {
				t.Fatalf("%s: expected post-COPY + seal error, got nil", mode)
			}
			if sealCalls != 2 {
				t.Fatalf("%s: SealLegacyDurableWrite calls = %d, want 2", mode, sealCalls)
			}
			pgErr = nil
			if !errors.As(err, &pgErr) {
				t.Fatalf("%s: expected *PGError, got %T (%v)", mode, err, err)
			}
			if pgErr.Code != SQLStateInternalError {
				t.Fatalf("%s: pgErr.Code = %q, want %q (msg=%q)", mode, pgErr.Code, SQLStateInternalError, pgErr.Message)
			}
			if !strings.Contains(pgErr.Message, "committed 2 rows") || !strings.Contains(pgErr.Message, "injected seal failure") {
				t.Fatalf("%s: pgErr.Message = %q, want both committed count and seal failure", mode, pgErr.Message)
			}
		})
	}
}
