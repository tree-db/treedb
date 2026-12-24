package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW6C6_SelectInTxChunkedSlabsAndTightMemoryBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Unit-check chunkers: 1st row exact allocation, multi-row bounded chunks
	// with 3-index cap clamping, and tight-budget fallback.
	{
		vc := txSelectValueChunker{cols: 3}
		first := vc.alloc(0, 0)
		if len(first) != 3 || cap(first) != 3 {
			t.Fatalf("first row values slice len=%d cap=%d, want 3/3", len(first), cap(first))
		}
		if vc.buf != nil {
			t.Fatalf("first row must not allocate a multi-row chunk buffer")
		}
		second := vc.alloc(0, 0)
		if len(second) != 3 || cap(second) != 3 {
			t.Fatalf("second row values slice len=%d cap=%d, want 3/3", len(second), cap(second))
		}
		if len(vc.buf) != txSelectValChunkStartRows*3 {
			t.Fatalf("second row chunk len=%d, want %d", len(vc.buf), txSelectValChunkStartRows*3)
		}
		// Appending to cap-clamped slice must not overwrite adjacent chunk slot.
		third := vc.alloc(0, 0)
		third[0] = query.Int64Value(777)
		_ = append(second, query.Int64Value(999))
		if third[0].Kind != query.KindInt64 || third[0].I64 != 777 {
			t.Fatalf("append to cap-clamped vals overwrote adjacent slot: got %+v", third[0])
		}

		// Tight budget must clamp or fall back to exact allocation without error.
		tightVC := txSelectValueChunker{cols: 2}
		_ = tightVC.alloc(200, 0) // row 0 exact
		rowBacking := int64(2) * int64(unsafe.Sizeof(query.Value{}))
		// Remaining budget fits only 1 row backing -> exact fallback (no chunk).
		gotTight := tightVC.alloc(rowBacking+10, 10)
		if len(gotTight) != 2 || cap(gotTight) != 2 {
			t.Fatalf("tight budget values slice len=%d cap=%d, want 2/2", len(gotTight), cap(gotTight))
		}
		if tightVC.buf != nil {
			t.Fatalf("tight budget allocated speculative chunk of len=%d", len(tightVC.buf))
		}

		// Byte chunker: 1st ID exact, multi-row 4 KiB bounded, cap-clamped, >2 KiB direct.
		ic := txSelectByteChunker{}
		id0 := ic.copyID([]byte("k000"), 0, 0)
		if string(id0) != "k000" || cap(id0) != 4 || ic.buf != nil {
			t.Fatalf("first ID not exact: %q cap=%d bufNil=%v", id0, cap(id0), ic.buf == nil)
		}
		id1 := ic.copyID([]byte("k001"), 0, 0)
		id2 := ic.copyID([]byte("k002"), 0, 0)
		if cap(id1) != 4 || cap(id2) != 4 {
			t.Fatalf("chunked IDs not cap-clamped: cap1=%d cap2=%d", cap(id1), cap(id2))
		}
		_ = append(id1, 'X')
		if string(id2) != "k002" {
			t.Fatalf("append to cap-clamped ID overwrote neighbor: got %q", id2)
		}
		bigID := bytes.Repeat([]byte("a"), txSelectIDDirectMinBytes+16)
		bigCopy := ic.copyID(bigID, 0, 0)
		if !bytes.Equal(bigCopy, bigID) || cap(bigCopy) != len(bigID) {
			t.Fatalf("large ID not direct-copied: len=%d cap=%d", len(bigCopy), cap(bigCopy))
		}
		if emptyCopy := ic.copyID([]byte{}, 0, 0); emptyCopy != nil {
			t.Fatalf("empty ID expected nil, got %v", emptyCopy)
		}
	}

	// 2. End-to-end executeSelectInTx tests: multi-row IN ORDER BY FOR UPDATE,
	// 1-row PK = ?, LIMIT/OFFSET, and exact-boundary MaxMemoryBytes.
	db, conn := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts_w6c6 (id INT PRIMARY KEY, balance INT, tag TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const totalRows = 300
	for i := 1; i <= totalRows; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts_w6c6 (id, balance, tag) VALUES ($1, $2, $3)`, i, i*100, fmt.Sprintf("acct-%04d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// Multi-row IN (...) ORDER BY id DESC FOR UPDATE spanning multiple chunk progressions (1 -> 16 -> 64 -> 256).
	{
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}

		var inList []string
		for i := 1; i <= 260; i++ {
			inList = append(inList, fmt.Sprintf("%d", i))
		}
		stmt, err := Parse(fmt.Sprintf(`SELECT id, balance, tag FROM accounts_w6c6 WHERE id IN (%s) ORDER BY id DESC FOR UPDATE`, strings.Join(inList, ",")))
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("Parse IN ORDER BY: %v", err)
		}
		sel := stmt.(*SelectStmt)
		col := openCollectionSharedOptionalInTx(conn.mgr, tx, sel.From.Name)
		_, res, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{})
		_ = tx.Abort()
		if err != nil {
			t.Fatalf("executeSelectInTx IN ORDER BY: %v", err)
		}
		if len(res.Rows) != 260 {
			t.Fatalf("got %d rows, want 260", len(res.Rows))
		}
		for idx, r := range res.Rows {
			wantID := int64(260 - idx)
			if cap(r.Values) != len(r.Values) {
				t.Fatalf("row %d Values not cap-clamped: len=%d cap=%d", idx, len(r.Values), cap(r.Values))
			}
			if cap(r.ID) != len(r.ID) {
				t.Fatalf("row %d ID not cap-clamped: len=%d cap=%d", idx, len(r.ID), cap(r.ID))
			}
			if r.Values[0].I64 != wantID || r.Values[1].I64 != wantID*100 || r.Values[2].AsString() != fmt.Sprintf("acct-%04d", wantID) {
				t.Fatalf("row %d mismatch: got %+v want id=%d", idx, r.Values, wantID)
			}
		}
	}

	// 1-row PK = ? FOR UPDATE
	{
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx 1-row: %v", err)
		}
		var id, bal int64
		var tag string
		if err := tx.QueryRowContext(ctx, `SELECT id, balance, tag FROM accounts_w6c6 WHERE id = $1 FOR UPDATE`, 42).Scan(&id, &bal, &tag); err != nil {
			_ = tx.Rollback()
			t.Fatalf("1-row SELECT FOR UPDATE: %v", err)
		}
		if id != 42 || bal != 4200 || tag != "acct-0042" {
			_ = tx.Rollback()
			t.Fatalf("1-row mismatch: got (%d, %d, %q)", id, bal, tag)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit 1-row: %v", err)
		}
	}

	// LIMIT / OFFSET multi-row query
	{
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx LIMIT/OFFSET: %v", err)
		}
		rs, err := tx.QueryContext(ctx, `SELECT id, balance FROM accounts_w6c6 WHERE id <= 100 ORDER BY id ASC LIMIT 10 OFFSET 25`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("LIMIT/OFFSET query: %v", err)
		}
		var got []int64
		for rs.Next() {
			var id, bal int64
			if err := rs.Scan(&id, &bal); err != nil {
				_ = rs.Close()
				_ = tx.Rollback()
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, id)
		}
		_ = rs.Close()
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit LIMIT/OFFSET: %v", err)
		}
		if len(got) != 10 || got[0] != 26 || got[9] != 35 {
			t.Fatalf("LIMIT/OFFSET got %v, want [26..35]", got)
		}
	}

	// Tight MaxMemoryBytes: compute exact rowBytes for 5 rows and verify that
	// budget == exact succeeds (chunking never causes false refusal) while
	// budget == exact - 1 fails with ErrMemoryLimitExceeded!
	{
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction budget: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		stmt, err := Parse(`SELECT id, balance, tag FROM accounts_w6c6 WHERE id IN (1, 2, 3, 4, 5) ORDER BY id ASC`)
		if err != nil {
			t.Fatalf("Parse budget: %v", err)
		}
		sel := stmt.(*SelectStmt)
		col := openCollectionSharedOptionalInTx(conn.mgr, tx, sel.From.Name)

		_, unbounded, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("unbounded executeSelectInTx: %v", err)
		}
		var exactBytes int64
		for _, r := range unbounded.Rows {
			rb := int64(len(r.ID)) + 64
			for _, v := range r.Values {
				rb += query.ValueApproxBytes(v)
			}
			// ORDER BY id adds one Int64 value per row.
			rb += query.ValueApproxBytes(r.Values[0])
			exactBytes += rb
		}

		// Exact budget must succeed.
		_, resExact, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: exactBytes})
		if err != nil {
			t.Fatalf("exact MaxMemoryBytes (%d) falsely refused: %v", exactBytes, err)
		}
		if len(resExact.Rows) != 5 {
			t.Fatalf("exact budget returned %d rows, want 5", len(resExact.Rows))
		}

		// Exact - 1 must refuse with ErrMemoryLimitExceeded.
		_, _, err = executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: exactBytes - 1})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("MaxMemoryBytes=%d got err=%v, want ErrMemoryLimitExceeded", exactBytes-1, err)
		}
	}
}

func TestW6C6_StageDeltaRebasesAndStagedTemplateJSONSlab(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Unit-test setStagedTemplateJSONBatch & stagedTemplateJSONSlab isolation,
	// cap clamping, 64 KiB chunk bound, >32 KiB direct copy, and n==1 exact copy.
	{
		// n == 1 exact single copy
		var singleMap map[string]map[string][]byte
		src1 := []byte(`{"id":1,"v":"hello"}`)
		setStagedTemplateJSONBatch(&singleMap, "t", [][]byte{[]byte("1")}, [][]byte{src1})
		got1 := singleMap["t"]["1"]
		if string(got1) != string(src1) || cap(got1) != len(src1) {
			t.Fatalf("n==1 got %q cap=%d, want %q cap=%d", got1, cap(got1), src1, len(src1))
		}
		src1[0] = 'X'
		if got1[0] != '{' {
			t.Fatalf("n==1 aliased caller buffer")
		}

		// Multi-row > 64 KiB total plus > 32 KiB direct entry and empty entry
		const n = 900
		ids := make([][]byte, n)
		raws := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("k%04d", i))
			switch i {
			case 0:
				raws[i] = []byte{}
			case 50:
				raws[i] = bytes.Repeat([]byte("L"), stagedTemplateJSONDirectMinBytes+128)
			default:
				raws[i] = []byte(fmt.Sprintf(`{"id":%d,"payload":"%s"}`, i, strings.Repeat("p", 80)))
			}
		}
		var batchMap map[string]map[string][]byte
		setStagedTemplateJSONBatch(&batchMap, "t", ids, raws)
		tbl := batchMap["t"]
		if len(tbl) != n {
			t.Fatalf("batchMap len=%d, want %d", len(tbl), n)
		}
		if tbl["k0000"] != nil {
			t.Fatalf("empty rawJSON expected nil, got %v", tbl["k0000"])
		}
		// Mutate originals and append to every entry's slice to verify immutability & cap-clamping.
		origSnapshots := make([][]byte, n)
		for i := 0; i < n; i++ {
			origSnapshots[i] = append([]byte(nil), raws[i]...)
			if len(raws[i]) > 0 {
				raws[i][0] = '!'
			}
		}
		for i := 1; i < n; i++ {
			got := tbl[string(ids[i])]
			if !bytes.Equal(got, origSnapshots[i]) {
				t.Fatalf("entry %d corrupted after input mutation", i)
			}
			if cap(got) != len(got) {
				t.Fatalf("entry %d not cap-clamped: len=%d cap=%d", i, len(got), cap(got))
			}
			_ = append(got, 'Z')
		}
		// Re-check all entries untouched after appends.
		for i := 1; i < n; i++ {
			if !bytes.Equal(tbl[string(ids[i])], origSnapshots[i]) {
				t.Fatalf("entry %d corrupted after neighbor append", i)
			}
		}
	}

	// 2. End-to-end SQL transaction: template-v1 batch INSERT + multi-row UPDATE FROM
	// delta rebase (> 8 rows) + CHECK rollback + commit verification.
	db, _ := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, `CREATE TABLE ledger_w6c6 (id INT PRIMARY KEY, balance INT CHECK (balance >= 0), note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE ledger_w6c6: %v", err)
	}
	const numRows = 64
	var insVals []string
	for i := 1; i <= numRows; i++ {
		insVals = append(insVals, fmt.Sprintf("(%d, 1000, 'init-%d')", i, i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ledger_w6c6 (id, balance, note) VALUES `+strings.Join(insVals, ",")); err != nil {
		t.Fatalf("batch INSERT: %v", err)
	}

	// Multi-row UPDATE ... FROM (VALUES ...) exercising stageDeltaRebases + ReserveStagedWrites.
	{
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx delta rebase: %v", err)
		}
		var updVals []string
		for i := 1; i <= numRows; i++ {
			updVals = append(updVals, fmt.Sprintf("(%d, %d)", i, i*5))
		}
		beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
		res, err := tx.ExecContext(ctx, `UPDATE ledger_w6c6 AS a SET balance = a.balance + v.delta FROM (VALUES `+strings.Join(updVals, ",")+`) AS v(id, delta) WHERE a.id = v.id`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("UPDATE FROM delta rebase: %v", err)
		}
		aff, _ := res.RowsAffected()
		if aff != numRows {
			_ = tx.Rollback()
			t.Fatalf("RowsAffected=%d, want %d", aff, numRows)
		}
		if sqlReadCommittedDeltaRebaseHits.Load() <= beforeHits {
			_ = tx.Rollback()
			t.Fatalf("expected stageDeltaRebases fast path hit")
		}

		// Trigger a CHECK violation in a second UPDATE ... FROM to verify
		// statement rollback preserves all 64 earlier staged updates cleanly.
		if _, err := tx.ExecContext(ctx, `UPDATE ledger_w6c6 AS a SET balance = a.balance + v.delta FROM (VALUES (1, -100), (2, -99999)) AS v(id, delta) WHERE a.id = v.id`); err == nil {
			_ = tx.Rollback()
			t.Fatalf("expected CHECK violation on negative balance")
		}

		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit delta rebase: %v", err)
		}
	}

	// Verify final balances after commit.
	for i := 1; i <= numRows; i++ {
		var bal int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM ledger_w6c6 WHERE id = $1`, i).Scan(&bal); err != nil {
			t.Fatalf("SELECT id=%d: %v", i, err)
		}
		if want := int64(1000 + i*5); bal != want {
			t.Fatalf("id=%d balance=%d, want %d", i, bal, want)
		}
	}

	// Template-v1 multi-row INSERT + UPDATE + ROLLBACK inside a transaction.
	if _, err := db.ExecContext(ctx, `CREATE TABLE tv1_w6c6 (id INT PRIMARY KEY, v INT, msg TEXT) WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE TABLE tv1_w6c6: %v", err)
	}
	{
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx tv1: %v", err)
		}
		var rows []string
		for i := 1; i <= 40; i++ {
			rows = append(rows, fmt.Sprintf("(%d, %d, 'msg-%03d')", i, i, i))
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO tv1_w6c6 (id, v, msg) VALUES `+strings.Join(rows, ",")); err != nil {
			_ = tx.Rollback()
			t.Fatalf("INSERT tv1: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("SAVEPOINT: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE tv1_w6c6 SET v = v + 100, msg = 'updated' WHERE id <= 20`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("UPDATE tv1: %v", err)
		}
		var gotV int64
		var gotMsg string
		if err := tx.QueryRowContext(ctx, `SELECT v, msg FROM tv1_w6c6 WHERE id = 10`).Scan(&gotV, &gotMsg); err != nil {
			_ = tx.Rollback()
			t.Fatalf("RYOW SELECT tv1: %v", err)
		}
		if gotV != 110 || gotMsg != "updated" {
			_ = tx.Rollback()
			t.Fatalf("RYOW tv1 got (%d, %q), want (110, 'updated')", gotV, gotMsg)
		}
		if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
		}
		if err := tx.QueryRowContext(ctx, `SELECT v, msg FROM tv1_w6c6 WHERE id = 10`).Scan(&gotV, &gotMsg); err != nil {
			_ = tx.Rollback()
			t.Fatalf("post-savepoint SELECT tv1: %v", err)
		}
		if gotV != 10 || gotMsg != "msg-010" {
			_ = tx.Rollback()
			t.Fatalf("post-savepoint tv1 got (%d, %q), want (10, 'msg-010')", gotV, gotMsg)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback tv1: %v", err)
		}
	}
	var cnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tv1_w6c6`).Scan(&cnt); err != nil {
		t.Fatalf("COUNT tv1: %v", err)
	}
	if cnt != 0 {
		t.Fatalf("rolled back tv1 table has %d rows, want 0", cnt)
	}
}

func TestW6C6_ListReferencingFKsInTxZeroCopyAndParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, `CREATE TABLE parent_fk (id INT PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE parent_fk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE unrelated_fk (id INT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE unrelated_fk: %v", err)
	}

	// 1. No referencing FKs: returns empty slice cleanly.
	{
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction no-FK: %v", err)
		}
		refs, err := listReferencingFKsInTx(conn.mgr, tx, "parent_fk")
		_ = tx.Abort()
		if err != nil {
			t.Fatalf("listReferencingFKsInTx no-FK: %v", err)
		}
		if len(refs) != 0 {
			t.Fatalf("expected 0 referencing FKs, got %d", len(refs))
		}
	}

	// 2. Create multiple child tables in non-alphabetical order, including one
	// with TWO FKs referencing parent_fk, to verify deterministic sorting and
	// deep-clone isolation of returned referencingFKs.
	if _, err := db.ExecContext(ctx, `CREATE TABLE z_child (id INT PRIMARY KEY, pid INT REFERENCES parent_fk(id) ON DELETE RESTRICT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE z_child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE a_child (id INT PRIMARY KEY, p1 INT REFERENCES parent_fk(id) ON DELETE CASCADE, p2 INT REFERENCES parent_fk(id) ON UPDATE RESTRICT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE a_child: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE m_child (id INT PRIMARY KEY, pid INT REFERENCES parent_fk(id)) ENGINE = row`); err != nil {
		t.Fatalf("CREATE m_child: %v", err)
	}

	{
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction multi-FK: %v", err)
		}
		refs, err := listReferencingFKsInTx(conn.mgr, tx, "parent_fk")
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("listReferencingFKsInTx multi-FK: %v", err)
		}

		// Compare against reference listAllVisibleMetasInTx scan.
		metas, err := listAllVisibleMetasInTx(conn.mgr, tx)
		_ = tx.Abort()
		if err != nil {
			t.Fatalf("listAllVisibleMetasInTx: %v", err)
		}
		var wantTables []string
		var wantCols []string
		for _, m := range metas {
			if m.Options.RowSchema == nil {
				continue
			}
			for _, fk := range m.Options.RowSchema.ForeignKeys {
				if fk.RefTable == "parent_fk" {
					wantTables = append(wantTables, m.Name)
					wantCols = append(wantCols, strings.Join(fk.Columns, ","))
				}
			}
		}
		if len(refs) != len(wantTables) || len(refs) != 4 {
			t.Fatalf("got %d refs, want 4 (%v)", len(refs), wantTables)
		}
		for i, ref := range refs {
			if ref.childTable != wantTables[i] {
				t.Fatalf("ref[%d].childTable=%q, want %q", i, ref.childTable, wantTables[i])
			}
			if gotCols := strings.Join(ref.fk.Columns, ","); gotCols != wantCols[i] {
				t.Fatalf("ref[%d].fk.Columns=%q, want %q", i, gotCols, wantCols[i])
			}
		}

		// Mutate returned referencingFK slices/meta aggressively and verify
		// subsequent catalog reads remain completely uncorrupted (no borrowed pointers!).
		refs[0].fk.Columns[0] = "CORRUPTED_COL"
		refs[0].fk.RefColumns[0] = "CORRUPTED_REF"
		refs[0].childMeta.Options.RowSchema.ForeignKeys[0].RefTable = "CORRUPTED_TABLE"
		refs[0].childMeta.Options.RowSchema.Columns[0].Name = "CORRUPTED_SCHEMA_COL"

		refsAgain, err := listReferencingFKsInTx(conn.mgr, nil, "parent_fk")
		if err != nil {
			t.Fatalf("listReferencingFKsInTx after mutation: %v", err)
		}
		if len(refsAgain) != 4 {
			t.Fatalf("refsAgain len=%d, want 4", len(refsAgain))
		}
		if refsAgain[0].fk.Columns[0] != "p1" || refsAgain[0].fk.RefColumns[0] != "id" ||
			refsAgain[0].childMeta.Options.RowSchema.ForeignKeys[0].RefTable != "parent_fk" ||
			refsAgain[0].childMeta.Options.RowSchema.Columns[0].Name != "id" {
			t.Fatalf("borrowed catalog metadata was mutated: %+v", refsAgain[0])
		}
	}

	// 3. Staged DDL inside a transaction (CREATE TABLE ... REFERENCES & DROP TABLE)
	// must bypass the native-cut fast path and reflect uncommitted DDL accurately.
	{
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx staged DDL: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `CREATE TABLE b_staged_child (id INT PRIMARY KEY, pid INT REFERENCES parent_fk(id)) ENGINE = row`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("staged CREATE TABLE: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE m_child`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("staged DROP TABLE m_child: %v", err)
		}
		// DROP TABLE parent_fk must still be blocked by incoming FKs (including staged b_staged_child).
		if _, err := tx.ExecContext(ctx, `DROP TABLE parent_fk`); err == nil {
			_ = tx.Rollback()
			t.Fatalf("expected DROP TABLE parent_fk to fail due to referencing FKs")
		}
		// Drop all remaining referencing tables (including staged b_staged_child), then DROP parent_fk succeeds!
		for _, tbl := range []string{"a_child", "b_staged_child", "z_child"} {
			if _, err := tx.ExecContext(ctx, `DROP TABLE `+tbl); err != nil {
				_ = tx.Rollback()
				t.Fatalf("staged DROP TABLE %s: %v", tbl, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `DROP TABLE parent_fk`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("DROP TABLE parent_fk after dropping children: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback staged DDL: %v", err)
		}
	}

	// After rollback, all 4 original FKs must still be visible.
	refsPostRollback, err := listReferencingFKsInTx(conn.mgr, nil, "parent_fk")
	if err != nil {
		t.Fatalf("listReferencingFKsInTx post-rollback: %v", err)
	}
	if len(refsPostRollback) != 4 {
		t.Fatalf("post-rollback refs len=%d, want 4", len(refsPostRollback))
	}
}

func TestW6C6_OpenCollectionSharedConcurrentDMLAndDDL_Race(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _ := openBatchStagingTestDB(t)
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(16)

	if _, err := db.ExecContext(ctx, `CREATE TABLE hot_shared (id INT PRIMARY KEY, v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE hot_shared: %v", err)
	}
	for i := 1; i <= 32; i++ {
		if _, err := db.ExecContext(ctx, `INSERT INTO hot_shared (id, v) VALUES ($1, $2)`, i, i); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)

	// Concurrent DML workers using OpenCollectionShared inside sql/txn.go.
	for w := 0; w < 6; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 25; iter++ {
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("w%d BeginTx: %w", workerID, err)
					return
				}
				id := (workerID*5+iter)%32 + 1
				var v int64
				if err := tx.QueryRowContext(ctx, `SELECT v FROM hot_shared WHERE id = $1 FOR UPDATE`, id).Scan(&v); err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w%d SELECT: %w", workerID, err)
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE hot_shared SET v = v + 1 WHERE id = $1`, id); err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w%d UPDATE: %w", workerID, err)
					return
				}
				if err := tx.Commit(); err != nil {
					errCh <- fmt.Errorf("w%d Commit: %w", workerID, err)
					return
				}
			}
		}()
	}

	// Concurrent DDL worker creating, altering, and dropping sibling tables.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for iter := 0; iter < 10; iter++ {
			tbl := fmt.Sprintf("ephemeral_ddl_%d", iter)
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id INT PRIMARY KEY, x INT) ENGINE = row`, tbl)); err != nil {
				errCh <- fmt.Errorf("CREATE %s: %w", tbl, err)
				return
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, x) VALUES (1, %d)`, tbl, iter)); err != nil {
				errCh <- fmt.Errorf("INSERT %s: %w", tbl, err)
				return
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s ADD COLUMN y INT`, tbl)); err != nil {
				errCh <- fmt.Errorf("ALTER %s: %w", tbl, err)
				return
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`DROP TABLE %s`, tbl)); err != nil {
				errCh <- fmt.Errorf("DROP %s: %w", tbl, err)
				return
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent DML/DDL error: %v", err)
	}
}

func BenchmarkListReferencingFKsInTx_NoFK(b *testing.B) {
	ctx := context.Background()
	db, conn := openBatchStagingBenchDB(b)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts_fk_bench (id INT PRIMARY KEY, balance INT, name TEXT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE accounts_fk_bench: %v", err)
	}
	for i := 0; i < 15; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE sibling_tbl_%02d (id INT PRIMARY KEY, v INT, note TEXT) ENGINE = row`, i)); err != nil {
			b.Fatalf("CREATE sibling_%02d: %v", i, err)
		}
	}

	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Warm up catalog cache.
	if refs, err := listReferencingFKsInTx(conn.mgr, tx, "accounts_fk_bench"); err != nil || len(refs) != 0 {
		b.Fatalf("warmup listReferencingFKsInTx: refs=%d err=%v", len(refs), err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		refs, err := listReferencingFKsInTx(conn.mgr, tx, "accounts_fk_bench")
		if err != nil {
			b.Fatalf("listReferencingFKsInTx: %v", err)
		}
		if len(refs) != 0 {
			b.Fatalf("unexpected refs=%d", len(refs))
		}
	}
}
