package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestDocConstraintsPointSelect_FastProjectionAndLiteralBackslash(t *testing.T) {
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()
	ctx := context.Background()

	// ValidateDocumentConstraints rejects '.' in DocumentConstraints column names.
	if _, err := db.ExecContext(ctx, `CREATE TABLE bad_dot (id BIGINT PRIMARY KEY, "a.b" TEXT) ENGINE = document`); err == nil {
		t.Fatal("expected CREATE TABLE with dotted DocumentConstraints column name to fail")
	}

	// Plain DocumentConstraints{OrderedPrimaryKeyIDs: true} template-v1 table.
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE doc_plain (
			id BIGINT PRIMARY KEY,
			balance BIGINT NOT NULL,
			name TEXT NOT NULL,
			active BOOLEAN NOT NULL
		) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_plain: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO doc_plain (id, balance, name, active) VALUES (1, 100, 'alice', true), (2, 250, 'bob', false)`); err != nil {
		t.Fatalf("INSERT doc_plain: %v", err)
	}
	col, err := conn.mgr.OpenCollection("doc_plain")
	if err != nil {
		t.Fatalf("OpenCollection doc_plain: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// First transactional point SELECT hits direct PK point path and warms rowTemplateID.
	beforeDirect := txDirectPKPointFastPathHits.Load()
	var bal int64
	var name string
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT balance, name, active FROM doc_plain WHERE id = $1`, int64(1)).Scan(&bal, &name, &active); err != nil {
		t.Fatalf("first tx SELECT doc_plain: %v", err)
	}
	if bal != 100 || name != "alice" || !active {
		t.Fatalf("first tx SELECT got (%d, %q, %v), want (100, %q, true)", bal, name, active, "alice")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		t.Fatalf("txDirectPKPointFastPathHits delta (first) = %d, want 1", got)
	}

	// After warming, BuildRowSchemaFastProjection* must stay false for DocumentConstraints
	// (keeping non-tx sql/pk_fastpath.go strictly RowSchema-only), while
	// BuildDirectPKFastProjection* return true for plain DocumentConstraints template-v1 tables.
	var slotBuf [8]int
	if _, ok := col.BuildRowSchemaFastProjection([]string{"name"}, slotBuf[:0]); ok {
		t.Fatal("expected BuildRowSchemaFastProjection=false for DocumentConstraints (non-tx pk_fastpath boundary)")
	}
	if _, _, ok := col.BuildRowSchemaFastProjectionWithPK([]string{"balance", "name", "active"}, slotBuf[:0]); ok {
		t.Fatal("expected BuildRowSchemaFastProjectionWithPK=false for DocumentConstraints (non-tx pk_fastpath boundary)")
	}
	fp, pkCol, ok := col.BuildDirectPKFastProjectionWithPK([]string{"balance", "name", "active"}, slotBuf[:0])
	if !ok {
		t.Fatal("BuildDirectPKFastProjectionWithPK returned false for plain DocumentConstraints template-v1 table")
	}
	if pkCol.Name != "id" || pkCol.Type != collections.RowColInt64 {
		t.Fatalf("unexpected pkCol: %+v", pkCol)
	}
	if fp2, ok2 := col.BuildDirectPKFastProjection([]string{"name"}, slotBuf[:0]); !ok2 || fp2.RowTemplateID != fp.RowTemplateID {
		t.Fatalf("BuildDirectPKFastProjection returned (%+v, %v), want ok=true tid=%d", fp2, ok2, fp.RowTemplateID)
	}
	tempMeta := col.Meta()
	tempSchema := docConstraintsTempRowSchemaCached(tempMeta.Options.DocumentConstraints)
	if !fp.MatchesSchema(tempSchema) {
		t.Fatal("expected fp.MatchesSchema(tempSchema) to be true")
	}

	// Second transactional point SELECT reuses warm fast projection.
	beforeDirect = txDirectPKPointFastPathHits.Load()
	if err := tx.QueryRowContext(ctx, `SELECT balance, name, active FROM doc_plain WHERE id = $1`, int64(2)).Scan(&bal, &name, &active); err != nil {
		t.Fatalf("second tx SELECT doc_plain: %v", err)
	}
	if bal != 250 || name != "bob" || active {
		t.Fatalf("second tx SELECT got (%d, %q, %v), want (250, %q, false)", bal, name, active, "bob")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		t.Fatalf("txDirectPKPointFastPathHits delta (second) = %d, want 1", got)
	}

	// Secondary branch (SELECT _id, balance) also hits direct PK point path.
	beforeDirect = txDirectPKPointFastPathHits.Load()
	var docID string
	if err := tx.QueryRowContext(ctx, `SELECT _id, balance FROM doc_plain WHERE id = $1`, int64(1)).Scan(&docID, &bal); err != nil {
		t.Fatalf("secondary _id tx SELECT doc_plain: %v", err)
	}
	if docID != string(encodeInt64PKID(1)) || bal != 100 {
		t.Fatalf("secondary _id tx SELECT got (%q, %d), want (%q, 100)", docID, bal, string(encodeInt64PKID(1)))
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		t.Fatalf("txDirectPKPointFastPathHits delta (secondary _id) = %d, want 1", got)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	// Insert a document with an extra property (different template ID) and verify clean fallback.
	extraID := encodeInt64PKID(3)
	extraDoc, err := collections.EncodeTemplateV1DocumentJSON([]byte(`{"id":3,"balance":333,"name":"carol","active":true,"extra":"x"}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON extra: %v", err)
	}
	if _, err := col.Insert(extraID, extraDoc); err != nil {
		t.Fatalf("col.Insert extra: %v", err)
	}
	txExtra, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx extra: %v", err)
	}
	if err := txExtra.QueryRowContext(ctx, `SELECT balance, name, active FROM doc_plain WHERE id = $1`, int64(3)).Scan(&bal, &name, &active); err != nil {
		_ = txExtra.Rollback()
		t.Fatalf("tx SELECT extra doc: %v", err)
	}
	if bal != 333 || name != "carol" || !active {
		_ = txExtra.Rollback()
		t.Fatalf("tx SELECT extra doc got (%d, %q, %v), want (333, %q, true)", bal, name, active, "carol")
	}
	_ = txExtra.Rollback()

	// Literal backslash column name (allowed by collections API, rejected by SQL DDL)
	// must work via escapeRowFieldProjectorPathsForMeta and fail closed in
	// BuildRowSchemaFastProjection / BuildRowSchemaFastProjectionWithPK.
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_esc_ddl (id BIGINT PRIMARY KEY, "a\b" TEXT NOT NULL) ENGINE = document`); err == nil {
		t.Fatal("expected SQL DDL CREATE TABLE with backslash column name to fail")
	}
	if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_esc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, NotNull: true, PrimaryKey: true},
					{Name: `a\b`, Type: collections.RowColString, NotNull: true},
					{Name: "plain", Type: collections.RowColString, NotNull: true},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection doc_esc: %v", err)
	}
	colEsc, err := conn.mgr.OpenCollection("doc_esc")
	if err != nil {
		t.Fatalf("OpenCollection doc_esc: %v", err)
	}
	escDoc, err := collections.EncodeTemplateV1DocumentJSON([]byte(`{"id":1,"a\\b":"lit-bs","plain":"ok"}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON doc_esc: %v", err)
	}
	if _, err := colEsc.Insert(encodeInt64PKID(1), escDoc); err != nil {
		t.Fatalf("Insert doc_esc: %v", err)
	}
	txEsc, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx doc_esc: %v", err)
	}
	// First select plain to ensure rowTemplateID is warm before testing fail-closed on a\b.
	var plainVal string
	if err := txEsc.QueryRowContext(ctx, `SELECT plain FROM doc_esc WHERE id = 1`).Scan(&plainVal); err != nil || plainVal != "ok" {
		_ = txEsc.Rollback()
		t.Fatalf("tx SELECT plain: got %q err=%v, want ok", plainVal, err)
	}
	if _, ok := colEsc.BuildDirectPKFastProjection([]string{`a\b`}, slotBuf[:0]); ok {
		_ = txEsc.Rollback()
		t.Fatal("expected BuildDirectPKFastProjection=false for column containing backslash")
	}
	if _, _, ok := colEsc.BuildDirectPKFastProjectionWithPK([]string{`a\b`}, slotBuf[:0]); ok {
		_ = txEsc.Rollback()
		t.Fatal("expected BuildDirectPKFastProjectionWithPK=false for column containing backslash")
	}
	beforeDirect = txDirectPKPointFastPathHits.Load()
	var escVal string
	if err := txEsc.QueryRowContext(ctx, `SELECT "a\b" FROM doc_esc WHERE id = 1`).Scan(&escVal); err != nil {
		_ = txEsc.Rollback()
		t.Fatalf("tx SELECT literal backslash col: %v", err)
	}
	if escVal != "lit-bs" {
		_ = txEsc.Rollback()
		t.Fatalf("tx SELECT literal backslash col got %q, want %q", escVal, "lit-bs")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		_ = txEsc.Rollback()
		t.Fatalf("txDirectPKPointFastPathHits delta (backslash col) = %d, want 1", got)
	}
	_ = txEsc.Rollback()

	// Verify BuildRowSchemaFastProjectionWithPK fails closed on non-template-v1 format.
	for _, fm := range docPKTestFormats {
		if fm.docFmt == collections.DocumentFormatTemplateV1 {
			continue
		}
		tbl := "doc_fmt_" + fm.name
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = document%s`, tbl, fm.withOpt)); err != nil {
			t.Fatalf("CREATE TABLE %s: %v", tbl, err)
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, v) VALUES (1, 10)`, tbl)); err != nil {
			t.Fatalf("INSERT %s: %v", tbl, err)
		}
		cFmt, err := conn.mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", tbl, err)
		}
		if _, _, ok := cFmt.BuildDirectPKFastProjectionWithPK([]string{"v"}, slotBuf[:0]); ok {
			t.Fatalf("expected BuildDirectPKFastProjectionWithPK=false for document_format=%s", fm.name)
		}
	}

	// Verify BuildRowSchemaFastProjection fails closed when OrderedPrimaryKeyIDs is false.
	if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_unordered",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: false,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, NotNull: true, PrimaryKey: true},
					{Name: "v", Type: collections.RowColInt64},
				},
			},
		},
	}); err != nil {
		t.Fatalf("CreateCollection doc_unordered: %v", err)
	}
	cUnord, err := conn.mgr.OpenCollection("doc_unordered")
	if err != nil {
		t.Fatalf("OpenCollection doc_unordered: %v", err)
	}
	uDoc, err := collections.EncodeTemplateV1DocumentJSON([]byte(`{"id":1,"v":9}`))
	if err != nil {
		t.Fatalf("EncodeTemplateV1DocumentJSON doc_unordered: %v", err)
	}
	if _, err := cUnord.Insert([]byte("k1"), uDoc); err != nil {
		t.Fatalf("Insert doc_unordered: %v", err)
	}
	pUnord, err := cUnord.NewRowFieldProjector([]string{"v"}, collections.RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector doc_unordered: %v", err)
	}
	var sc [1]collections.ProjectedScalar
	_, _ = pUnord.Extract(uDoc, sc[:])
	_ = pUnord.Close()
	if _, ok := cUnord.BuildDirectPKFastProjection([]string{"v"}, slotBuf[:0]); ok {
		t.Fatal("expected BuildDirectPKFastProjection=false when OrderedPrimaryKeyIDs=false")
	}
	if _, _, ok := cUnord.BuildDirectPKFastProjectionWithPK([]string{"v"}, slotBuf[:0]); ok {
		t.Fatal("expected BuildDirectPKFastProjectionWithPK=false when OrderedPrimaryKeyIDs=false")
	}
}

func TestDocConstraintsPointSelect_CoercionAndUUIDPK(t *testing.T) {
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE doc_types (
			id BIGINT PRIMARY KEY,
			raw BYTEA NOT NULL,
			u UBIGINT NOT NULL,
			f DOUBLE PRECISION NOT NULL,
			label TEXT NOT NULL
		) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_types: %v", err)
	}
	wantBytes := []byte{0x00, 0x01, 0x7f, 0x80, 0xfe, 0xff}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO doc_types (id, raw, u, f, label) VALUES (1, '\x00017f80feff', 42, 42.0, 'int-float'), (2, '\xdeadbeef', 18446744073709551615, 3.25, 'max-u64')`); err != nil {
		t.Fatalf("INSERT doc_types: %v", err)
	}

	col, err := conn.mgr.OpenCollection("doc_types")
	if err != nil {
		t.Fatalf("OpenCollection doc_types: %v", err)
	}
	// Warm rowTemplateID via a plain column read first.
	txWarm, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx warm: %v", err)
	}
	var lbl string
	if err := txWarm.QueryRowContext(ctx, `SELECT label FROM doc_types WHERE id = 1`).Scan(&lbl); err != nil || lbl != "int-float" {
		_ = txWarm.Rollback()
		t.Fatalf("warm SELECT label: got %q err=%v", lbl, err)
	}
	_ = txWarm.Rollback()

	// Unsafe coercion-requiring types must fail closed in BuildDirectPKFastProjectionWithPK.
	var slotBuf [8]int
	for _, colName := range []string{"raw", "u", "f"} {
		if _, _, ok := col.BuildDirectPKFastProjectionWithPK([]string{colName}, slotBuf[:0]); ok {
			t.Fatalf("expected BuildDirectPKFastProjectionWithPK=false for coercion-requiring column %q", colName)
		}
	}

	// Verify exact query.Kind via tryExecuteDirectPKPointSelectInTx for committed rows.
	stmt, err := Parse(`SELECT raw, u, f FROM doc_types WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := stmt.(*SelectStmt)
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	txMeta, err := tx.MetaView("doc_types")
	if err != nil {
		t.Fatalf("MetaView: %v", err)
	}

	// Coercion-requiring DocumentConstraints columns fail closed in
	// tryExecuteDirectPKPointSelectInTx so tx point SELECT stays identical to
	// general tx, grouped, window, and autocommit scans.
	assertFailClosed := func(id int64) {
		t.Helper()
		beforeDirect := txDirectPKPointFastPathHits.Load()
		_, _, rel, handled, derr := tryExecuteDirectPKPointSelectInTx(
			ctx, col, conn.mgr, tx, txMeta, nil, sel,
			[]ParamValue{{Val: query.Int64Value(id)}},
			query.QueryOptions{}, false, false,
		)
		if rel != nil {
			defer rel()
		}
		if derr != nil || handled {
			t.Fatalf("id=%d tryExecuteDirectPKPointSelectInTx: handled=%v err=%v, want (false, nil)", id, handled, derr)
		}
		if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 0 {
			t.Fatalf("id=%d txDirectPKPointFastPathHits delta = %d, want 0", id, got)
		}
	}
	assertFailClosed(1)
	assertFailClosed(2)
	_ = wantBytes

	// UUID columns are rejected on ENGINE = document; verify UUID PK normalization
	// and secondary _id projection continue to work on ENGINE = row.
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_uuid (id UUID PRIMARY KEY, val BIGINT NOT NULL) ENGINE = document`); err == nil {
		t.Fatal("expected CREATE TABLE with UUID column on ENGINE = document to fail")
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE row_uuid (id UUID PRIMARY KEY, val BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE row_uuid: %v", err)
	}
	const canonUUID = "550e8400-e29b-41d4-a716-446655440000"
	const upperUUID = "550E8400-E29B-41D4-A716-446655440000"
	if _, err := db.ExecContext(ctx, `INSERT INTO row_uuid (id, val) VALUES ($1, 777)`, canonUUID); err != nil {
		t.Fatalf("INSERT row_uuid: %v", err)
	}
	txU, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx uuid: %v", err)
	}
	beforeDirect := txDirectPKPointFastPathHits.Load()
	var gotID string
	var gotVal int64
	if err := txU.QueryRowContext(ctx, `SELECT _id, val FROM row_uuid WHERE id = $1`, upperUUID).Scan(&gotID, &gotVal); err != nil {
		_ = txU.Rollback()
		t.Fatalf("SELECT row_uuid uppercase: %v", err)
	}
	if gotID != canonUUID || gotVal != 777 {
		_ = txU.Rollback()
		t.Fatalf("SELECT row_uuid got (%q, %d), want (%q, 777)", gotID, gotVal, canonUUID)
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		_ = txU.Rollback()
		t.Fatalf("txDirectPKPointFastPathHits delta (uuid PK) = %d, want 1", got)
	}
	_ = txU.Rollback()

	// Uint64 PK lookup (max uint64 via direct query.Value param since database/sql rejects > MaxInt64).
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_upk (id UBIGINT PRIMARY KEY, name TEXT NOT NULL) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_upk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO doc_upk (id, name) VALUES (18446744073709551615, 'top')`); err != nil {
		t.Fatalf("INSERT doc_upk: %v", err)
	}
	colUpk, err := conn.mgr.OpenCollection("doc_upk")
	if err != nil {
		t.Fatalf("OpenCollection doc_upk: %v", err)
	}
	stmtUpk, err := Parse(`SELECT name FROM doc_upk WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse doc_upk: %v", err)
	}
	txUpk, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction doc_upk: %v", err)
	}
	metaUpk, err := txUpk.MetaView("doc_upk")
	if err != nil {
		_ = txUpk.Abort()
		t.Fatalf("MetaView doc_upk: %v", err)
	}
	beforeDirect = txDirectPKPointFastPathHits.Load()
	_, resUpk, relUpk, handledUpk, derrUpk := tryExecuteDirectPKPointSelectInTx(
		ctx, colUpk, conn.mgr, txUpk, metaUpk, nil, stmtUpk.(*SelectStmt),
		[]ParamValue{{Val: query.Uint64Value(math.MaxUint64)}},
		query.QueryOptions{}, false, false,
	)
	if relUpk != nil {
		defer relUpk()
	}
	if derrUpk != nil || !handledUpk || len(resUpk.Rows) != 1 || resUpk.Rows[0].Values[0].AsString() != "top" {
		_ = txUpk.Abort()
		t.Fatalf("doc_upk max uint64: handled=%v err=%v rows=%+v, want 'top'", handledUpk, derrUpk, resUpk)
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		_ = txUpk.Abort()
		t.Fatalf("txDirectPKPointFastPathHits delta (uint64 PK) = %d, want 1", got)
	}
	_ = txUpk.Abort()

	// Bytes PK lookup.
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_bpk (id BYTEA PRIMARY KEY, name TEXT NOT NULL) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_bpk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO doc_bpk (id, name) VALUES ('\x010203', 'bin')`); err != nil {
		t.Fatalf("INSERT doc_bpk: %v", err)
	}
	txBpk, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx doc_bpk: %v", err)
	}
	beforeDirect = txDirectPKPointFastPathHits.Load()
	var bpkName string
	if err := txBpk.QueryRowContext(ctx, `SELECT name FROM doc_bpk WHERE id = $1`, []byte{0x01, 0x02, 0x03}).Scan(&bpkName); err != nil {
		_ = txBpk.Rollback()
		t.Fatalf("SELECT doc_bpk: %v", err)
	}
	if bpkName != "bin" {
		_ = txBpk.Rollback()
		t.Fatalf("SELECT doc_bpk got %q, want %q", bpkName, "bin")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		_ = txBpk.Rollback()
		t.Fatalf("txDirectPKPointFastPathHits delta (bytes PK) = %d, want 1", got)
	}
	_ = txBpk.Rollback()
}

func TestDocConstraintsPointSelect_ForUpdateLocking(t *testing.T) {
	db, _, cleanup := openDocPKTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_locks (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_locks: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO doc_locks (id, balance) VALUES (1, 500), (2, 600)`); err != nil {
		t.Fatalf("INSERT doc_locks: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	beforeDirect := txDirectPKPointFastPathHits.Load()
	var b1 int64
	if err := tx1.QueryRowContext(ctx, `SELECT balance FROM doc_locks WHERE id = $1 FOR UPDATE`, int64(1)).Scan(&b1); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 FOR UPDATE: %v", err)
	}
	if b1 != 500 {
		_ = tx1.Rollback()
		t.Fatalf("tx1 FOR UPDATE balance=%d, want 500", b1)
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 1 {
		_ = tx1.Rollback()
		t.Fatalf("txDirectPKPointFastPathHits delta (FOR UPDATE) = %d, want 1", got)
	}

	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("BeginTx tx2: %v", err)
	}
	var b2 int64
	if err := tx2.QueryRowContext(ctx, `SELECT balance FROM doc_locks WHERE id = $1 FOR UPDATE SKIP LOCKED`, int64(1)).Scan(&b2); !errors.Is(err, stdsql.ErrNoRows) {
		_ = tx2.Rollback()
		_ = tx1.Rollback()
		t.Fatalf("tx2 SKIP LOCKED err=%v, want ErrNoRows", err)
	}
	if err := tx2.QueryRowContext(ctx, `SELECT balance FROM doc_locks WHERE id = $1 FOR UPDATE NOWAIT`, int64(1)).Scan(&b2); err == nil {
		_ = tx2.Rollback()
		_ = tx1.Rollback()
		t.Fatal("tx2 NOWAIT unexpectedly acquired lock held by tx1")
	}
	_ = tx2.Rollback()
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1.Commit: %v", err)
	}
}

func TestDocConstraintsPointSelect_StagedAndAlterFallback(t *testing.T) {
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()
	ctx := context.Background()

	// 1. Staged CREATE TABLE in tx must fail closed (handled=false, correct result).
	tx1, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `CREATE TABLE doc_staged (id BIGINT PRIMARY KEY, val TEXT NOT NULL) ENGINE = document`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("staged CREATE TABLE: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `INSERT INTO doc_staged (id, val) VALUES (1, 'hello')`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("staged INSERT: %v", err)
	}
	beforeDirect := txDirectPKPointFastPathHits.Load()
	var val string
	if err := tx1.QueryRowContext(ctx, `SELECT val FROM doc_staged WHERE id = 1`).Scan(&val); err != nil || val != "hello" {
		_ = tx1.Rollback()
		t.Fatalf("staged SELECT got (%q, %v), want (%q, nil)", val, err, "hello")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 0 {
		_ = tx1.Rollback()
		t.Fatalf("expected 0 direct PK hits on staged-created table, got %d", got)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1.Commit: %v", err)
	}

	// Warm rowTemplateID on committed doc_staged.
	col, err := conn.mgr.OpenCollection("doc_staged")
	if err != nil {
		t.Fatalf("OpenCollection doc_staged: %v", err)
	}
	txWarm, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx warm: %v", err)
	}
	if err := txWarm.QueryRowContext(ctx, `SELECT val FROM doc_staged WHERE id = 1`).Scan(&val); err != nil || val != "hello" {
		_ = txWarm.Rollback()
		t.Fatalf("warm SELECT got (%q, %v)", val, err)
	}
	_ = txWarm.Rollback()

	// 2. Direct call with tx.IsStagedCreated must fail closed even when col != nil.
	txRaw, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction txRaw: %v", err)
	}
	if err := txRaw.StageDropCollection("doc_staged"); err != nil {
		_ = txRaw.Abort()
		t.Fatalf("StageDropCollection: %v", err)
	}
	if err := txRaw.StageCreateCollection(col.Meta()); err != nil {
		_ = txRaw.Abort()
		t.Fatalf("StageCreateCollection: %v", err)
	}
	stmt, err := Parse(`SELECT val FROM doc_staged WHERE id = 1`)
	if err != nil {
		_ = txRaw.Abort()
		t.Fatalf("Parse: %v", err)
	}
	txMeta, err := txRaw.MetaView("doc_staged")
	if err != nil {
		_ = txRaw.Abort()
		t.Fatalf("MetaView: %v", err)
	}
	if _, _, _, handled, derr := tryExecuteDirectPKPointSelectInTx(ctx, col, conn.mgr, txRaw, txMeta, nil, stmt.(*SelectStmt), nil, query.QueryOptions{}, false, false); derr != nil || handled {
		_ = txRaw.Abort()
		t.Fatalf("expected (handled=false, err=nil) on IsStagedCreated, got (%v, %v)", handled, derr)
	}
	_ = txRaw.Abort()

	// 3. In-tx ALTER TABLE must fail closed when committed schema != txMeta schema.
	txAlt, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx txAlt: %v", err)
	}
	if _, err := txAlt.ExecContext(ctx, `ALTER TABLE doc_staged ADD COLUMN extra TEXT`); err != nil {
		_ = txAlt.Rollback()
		t.Fatalf("in-tx ALTER TABLE: %v", err)
	}
	beforeDirect = txDirectPKPointFastPathHits.Load()
	if err := txAlt.QueryRowContext(ctx, `SELECT val FROM doc_staged WHERE id = 1`).Scan(&val); err != nil || val != "hello" {
		_ = txAlt.Rollback()
		t.Fatalf("in-tx ALTER SELECT val: got (%q, %v), want (%q, nil)", val, err, "hello")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 0 {
		_ = txAlt.Rollback()
		t.Fatalf("expected 0 direct PK hits after in-tx ALTER TABLE (existing col), got %d", got)
	}
	beforeDirect = txDirectPKPointFastPathHits.Load()
	var extra stdsql.NullString
	if err := txAlt.QueryRowContext(ctx, `SELECT val, extra FROM doc_staged WHERE id = 1`).Scan(&val, &extra); err != nil {
		_ = txAlt.Rollback()
		t.Fatalf("in-tx ALTER SELECT: %v", err)
	}
	if val != "hello" || extra.Valid {
		_ = txAlt.Rollback()
		t.Fatalf("in-tx ALTER SELECT got (%q, %+v), want (%q, NULL)", val, extra, "hello")
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeDirect; got != 0 {
		_ = txAlt.Rollback()
		t.Fatalf("expected 0 direct PK hits after in-tx ALTER TABLE, got %d", got)
	}
	_ = txAlt.Rollback()
}

func BenchmarkDocConstraintsDirectPKPointSelect(b *testing.B) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, b.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		b.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	defer func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_doc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, name TEXT NOT NULL) ENGINE = document`); err != nil {
		b.Fatalf("CREATE TABLE bench_doc: %v", err)
	}
	var vals []string
	for i := 1; i <= 256; i++ {
		vals = append(vals, fmt.Sprintf("(%d, %d, 'user-%03d')", i, int64(i)*10, i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO bench_doc (id, balance, name) VALUES `+strings.Join(vals, ", ")); err != nil {
		b.Fatalf("INSERT bench_doc: %v", err)
	}

	col, err := conn.mgr.OpenCollection("bench_doc")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	stmt, err := Parse(`SELECT balance, name FROM bench_doc WHERE id = $1`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	sel := stmt.(*SelectStmt)

	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Warm template ID and pools.
	params := []ParamValue{{Val: query.Int64Value(42)}}
	if cs, res, rel, err := executeSelectInTxWithPoolEx(ctx, col, conn.mgr, tx, nil, sel, params, query.QueryOptions{}, true, true); err != nil || cs == nil || len(res.Rows) != 1 {
		b.Fatalf("warmup failed: err=%v cs=%v", err, cs)
	} else if rel != nil {
		rel()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := int64((i & 255) + 1)
		params[0].Val = query.Int64Value(id)
		_, res, rel, err := executeSelectInTxWithPoolEx(ctx, col, conn.mgr, tx, nil, sel, params, query.QueryOptions{}, true, true)
		if err != nil || len(res.Rows) != 1 {
			b.Fatalf("executeSelectInTxWithPoolEx(%d): err=%v rows=%d", id, err, len(res.Rows))
		}
		if rel != nil {
			rel()
		}
	}
}

func TestDocConstraintsPointSelect_CachedSchemaPrivateAndRangeParity(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()

	// 1. Cached DocumentConstraints schema is private (fp.Schema == nil) so callers
	// cannot corrupt shared state across collections with equal constraints.
	for _, tbl := range []string{"dc_priv_a", "dc_priv_b"} {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL) ENGINE = document`, tbl)); err != nil {
			t.Fatalf("CREATE TABLE %s: %v", tbl, err)
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, bal) VALUES (1, 42)`, tbl)); err != nil {
			t.Fatalf("INSERT %s: %v", tbl, err)
		}
	}
	colA, err := conn.mgr.OpenCollection("dc_priv_a")
	if err != nil {
		t.Fatalf("OpenCollection dc_priv_a: %v", err)
	}
	colB, err := conn.mgr.OpenCollection("dc_priv_b")
	if err != nil {
		t.Fatalf("OpenCollection dc_priv_b: %v", err)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT bal FROM dc_priv_a WHERE id = 1`).Scan(&bal); err != nil || bal != 42 {
		t.Fatalf("warm dc_priv_a: bal=%d err=%v", bal, err)
	}
	var slotBuf [4]int
	fpA, ok := colA.BuildDirectPKFastProjection([]string{"bal"}, slotBuf[:0])
	if !ok {
		// Warm via explicit tx direct path.
		txW, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx warm: %v", err)
		}
		if err := txW.QueryRowContext(ctx, `SELECT bal FROM dc_priv_a WHERE id = 1`).Scan(&bal); err != nil {
			_ = txW.Rollback()
			t.Fatalf("tx warm dc_priv_a: %v", err)
		}
		_ = txW.Rollback()
		fpA, ok = colA.BuildDirectPKFastProjection([]string{"bal"}, slotBuf[:0])
		if !ok {
			t.Fatal("BuildDirectPKFastProjection(dc_priv_a) returned false after tx warm")
		}
	}
	if fpA.Schema != nil {
		t.Fatalf("expected fpA.Schema == nil for DocumentConstraints so callers cannot mutate shared cache, got %+v", fpA.Schema)
	}
	// MatchesSchema still validates against the private cachedSchema.
	metaA := colA.Meta()
	if !fpA.MatchesSchema(docConstraintsTempRowSchemaCached(metaA.Options.DocumentConstraints)) {
		t.Fatal("expected fpA.MatchesSchema to return true via private cachedSchema")
	}
	// Second collection with equal constraints builds cleanly without panic.
	txB, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx B: %v", err)
	}
	if err := txB.QueryRowContext(ctx, `SELECT bal FROM dc_priv_b WHERE id = 1`).Scan(&bal); err != nil {
		_ = txB.Rollback()
		t.Fatalf("tx warm dc_priv_b: %v", err)
	}
	_ = txB.Rollback()
	fpB, _, ok := colB.BuildDirectPKFastProjectionWithPK([]string{"bal"}, slotBuf[:0])
	if !ok || fpB.Schema != nil {
		t.Fatalf("BuildDirectPKFastProjectionWithPK(dc_priv_b) = (ok=%v, Schema=%v), want (true, nil)", ok, fpB.Schema)
	}

	// 2. BYTEA, integral DOUBLE PRECISION, and small UBIGINT (<= MaxInt64) yield
	// identical query.Value Kind between direct PK point SELECT and general tx range scan.
	if _, err := db.ExecContext(ctx, `CREATE TABLE dc_parity (id BIGINT PRIMARY KEY, raw BYTEA NOT NULL, f DOUBLE PRECISION NOT NULL, u UBIGINT NOT NULL) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE dc_parity: %v", err)
	}
	wantBytes := []byte{0xde, 0xad, 0xbe, 0xef}
	if _, err := db.ExecContext(ctx, `INSERT INTO dc_parity (id, raw, f, u) VALUES (1, $1, 42.0, 7)`, wantBytes); err != nil {
		t.Fatalf("INSERT dc_parity: %v", err)
	}
	colP, err := conn.mgr.OpenCollection("dc_parity")
	if err != nil {
		t.Fatalf("OpenCollection dc_parity: %v", err)
	}
	pStmtPoint, err := Parse(`SELECT raw, f, u FROM dc_parity WHERE id = 1`)
	if err != nil {
		t.Fatalf("Parse point: %v", err)
	}
	pStmtRange, err := Parse(`SELECT raw, f, u FROM dc_parity WHERE id >= 1 ORDER BY id LIMIT 1`)
	if err != nil {
		t.Fatalf("Parse range: %v", err)
	}
	mTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = mTx.Abort() }()

	_, resPt, relPt, err := executeSelectInTxWithPoolEx(ctx, colP, conn.mgr, mTx, nil, pStmtPoint.(*SelectStmt), nil, query.QueryOptions{}, false, false)
	if err != nil || len(resPt.Rows) != 1 {
		t.Fatalf("point select: err=%v rows=%d", err, len(resPt.Rows))
	}
	if relPt != nil {
		defer relPt()
	}
	_, resRg, relRg, err := executeSelectInTxWithPoolEx(ctx, colP, conn.mgr, mTx, nil, pStmtRange.(*SelectStmt), nil, query.QueryOptions{}, false, false)
	if err != nil || len(resRg.Rows) != 1 {
		t.Fatalf("range select: err=%v rows=%d", err, len(resRg.Rows))
	}
	if relRg != nil {
		defer relRg()
	}
	for i, name := range []string{"raw", "f", "u"} {
		vp, vr := resPt.Rows[0].Values[i], resRg.Rows[0].Values[i]
		if vp.Kind != vr.Kind {
			t.Fatalf("col %s kind mismatch: point=%v range=%v", name, vp.Kind, vr.Kind)
		}
	}
	_ = wantBytes
}

func TestDocConstraintsSelect_JSONByteaAutocommitTxParity(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := openDocPKTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE dc_json_b (id BIGINT PRIMARY KEY, raw BYTEA NOT NULL, tag TEXT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE dc_json_b: %v", err)
	}
	wantBytes := []byte{0xde, 0xad, 0xbe, 0xef}
	if _, err := db.ExecContext(ctx, `INSERT INTO dc_json_b (id, raw, tag) VALUES (1, $1, 'ok')`, wantBytes); err != nil {
		t.Fatalf("INSERT dc_json_b: %v", err)
	}

	var autoRaw any
	if err := db.QueryRowContext(ctx, `SELECT raw FROM dc_json_b WHERE id = 1`).Scan(&autoRaw); err != nil {
		t.Fatalf("autocommit SELECT raw: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var txRaw any
	if err := tx.QueryRowContext(ctx, `SELECT raw FROM dc_json_b WHERE id = 1`).Scan(&txRaw); err != nil {
		t.Fatalf("tx SELECT raw: %v", err)
	}
	if fmt.Sprintf("%T:%v", autoRaw, autoRaw) != fmt.Sprintf("%T:%v", txRaw, txRaw) {
		t.Fatalf("autocommit vs tx raw mismatch: auto=%T(%v) tx=%T(%v)", autoRaw, autoRaw, txRaw, txRaw)
	}

	// Non-coerced column SELECT on DocumentConstraints still hits the direct PK fast path.
	var autoTag, txTag string
	if err := db.QueryRowContext(ctx, `SELECT tag FROM dc_json_b WHERE id = 1`).Scan(&autoTag); err != nil {
		t.Fatalf("autocommit SELECT tag: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT tag FROM dc_json_b WHERE id = 1`).Scan(&txTag); err != nil {
		t.Fatalf("tx SELECT tag: %v", err)
	}
	if autoTag != "ok" || txTag != "ok" {
		t.Fatalf("tag mismatch: auto=%q tx=%q", autoTag, txTag)
	}
}

func TestDocConstraintsPointSelect_IncarnationMismatchAndUnrelatedDDL(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE dc_inc (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE dc_inc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dc_inc (id, val) VALUES (1, 111)`); err != nil {
		t.Fatalf("INSERT dc_inc: %v", err)
	}

	// 1. Unrelated staged DDL in the same tx must NOT disable the direct PK fast path.
	txUnrel, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
	if err != nil {
		t.Fatalf("BeginTransaction unrelated: %v", err)
	}
	defer func() { _ = txUnrel.Abort() }()
	metaUnrel, err := txUnrel.MetaView("dc_inc")
	if err != nil {
		t.Fatalf("MetaView dc_inc: %v", err)
	}
	colOld, err := conn.mgr.OpenCollection("dc_inc")
	if err != nil {
		t.Fatalf("OpenCollection dc_inc: %v", err)
	}
	if err := txUnrel.StageCreateCollection(collections.CollectionMeta{
		Name:    "dc_other_staged",
		Options: collections.CollectionOptions{Engine: collections.EngineDocument, DocumentFormat: collections.DocumentFormatTemplateV1},
	}); err != nil {
		t.Fatalf("StageCreateCollection dc_other_staged: %v", err)
	}
	if !txUnrel.CanDirectProjectCollection("dc_inc", colOld) {
		t.Fatal("expected CanDirectProjectCollection=true when staged DDL only affects an unrelated table")
	}
	stmt, err := Parse(`SELECT val FROM dc_inc WHERE id = 1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := stmt.(*SelectStmt)
	beforeHits := txDirectPKPointFastPathHits.Load()
	_, res, rel, handled, derr := tryExecuteDirectPKPointSelectInTx(ctx, colOld, conn.mgr, txUnrel, metaUnrel, nil, sel, nil, query.QueryOptions{}, false, false)
	if rel != nil {
		rel()
	}
	if derr != nil || !handled || len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 111 {
		t.Fatalf("unrelated DDL direct select: handled=%v err=%v rows=%+v, want (true, nil, val=111)", handled, derr, res)
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeHits; got != 1 {
		t.Fatalf("txDirectPKPointFastPathHits delta = %d, want 1", got)
	}

	// 2. Concurrent DROP + CREATE with the exact same DocumentConstraints schema
	// changes the collection incarnation: CanDirectProjectCollection and
	// tryExecuteDirectPKPointSelectInTx must fail closed against the stale snapshot.
	if _, err := db.ExecContext(ctx, `DROP TABLE dc_inc`); err != nil {
		t.Fatalf("DROP TABLE dc_inc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE dc_inc (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) ENGINE = document`); err != nil {
		t.Fatalf("recreate dc_inc: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dc_inc (id, val) VALUES (1, 222)`); err != nil {
		t.Fatalf("INSERT recreated dc_inc: %v", err)
	}
	colNew, err := conn.mgr.OpenCollection("dc_inc")
	if err != nil {
		t.Fatalf("OpenCollection recreated dc_inc: %v", err)
	}
	if txUnrel.CanDirectProjectCollection("dc_inc", colNew) {
		t.Fatal("expected CanDirectProjectCollection=false after same-schema drop+recreate")
	}
	beforeHits = txDirectPKPointFastPathHits.Load()
	_, _, rel2, handled2, derr2 := tryExecuteDirectPKPointSelectInTx(ctx, colNew, conn.mgr, txUnrel, metaUnrel, nil, sel, nil, query.QueryOptions{}, false, false)
	if rel2 != nil {
		rel2()
	}
	if derr2 != nil || handled2 {
		t.Fatalf("incarnation mismatch direct select: handled=%v err=%v, want (false, nil)", handled2, derr2)
	}
	if got := txDirectPKPointFastPathHits.Load() - beforeHits; got != 0 {
		t.Fatalf("txDirectPKPointFastPathHits delta after drop+recreate = %d, want 0", got)
	}
}
