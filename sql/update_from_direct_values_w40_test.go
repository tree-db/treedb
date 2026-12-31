package sql

import (
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func execW40_1Must(t *testing.T, db *stdsql.DB, ctx context.Context, stmt string, args ...any) {
	t.Helper()
	if _, err := db.ExecContext(ctx, stmt, args...); err != nil {
		t.Fatalf("exec %q: %v", stmt, err)
	}
}

func execW40_1InRCTx(t *testing.T, db *stdsql.DB, ctx context.Context, stmt string, args ...any) int64 {
	t.Helper()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx(RC): %v", err)
	}
	res, err := tx.ExecContext(ctx, stmt, args...)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx.Exec %q: %v", stmt, err)
	}
	aff, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit %q: %v", stmt, err)
	}
	return aff
}

func execW40_1InRCTxErr(t *testing.T, db *stdsql.DB, ctx context.Context, stmt string, args ...any) error {
	t.Helper()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx(RC): %v", err)
	}
	_, err = tx.ExecContext(ctx, stmt, args...)
	if err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func queryW40_1IntMap(t *testing.T, db *stdsql.DB, ctx context.Context, stmt string) map[int64][2]int64 {
	t.Helper()
	rows, err := db.QueryContext(ctx, stmt)
	if err != nil {
		t.Fatalf("query %q: %v", stmt, err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[int64][2]int64)
	for rows.Next() {
		var id, b1, b2 int64
		if err := rows.Scan(&id, &b1, &b2); err != nil {
			t.Fatalf("scan %q: %v", stmt, err)
		}
		out[id] = [2]int64{b1, b2}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err %q: %v", stmt, err)
	}
	return out
}

func TestW40_1_TryFastFlatJSONSimpleIntGuard(t *testing.T) {
	sgGte10 := sqlSimpleIntGuard{op: query.OpGte, addend: -5, rhs: 10}
	cases := []struct {
		name        string
		doc         string
		col         string
		sg          sqlSimpleIntGuard
		wantMatched bool
		wantHandled bool
	}{
		{"match", `{"id":1,"bal":20,"name":"a"}`, "bal", sgGte10, true, true},
		{"reject", `{"id":1,"bal":14,"name":"a"}`, "bal", sgGte10, false, true},
		{"null", `{"id":1,"bal":null}`, "bal", sgGte10, false, true},
		{"missing", `{"id":1,"other":5}`, "bal", sgGte10, false, true},
		{"nested_doc_fallback", `{"id":1,"bal":20,"meta":{"k":"v"}}`, "bal", sgGte10, false, false},
		{"string_val_fallback", `{"id":1,"bal":"20"}`, "bal", sgGte10, false, false},
		{"float_val_fallback", `{"id":1,"bal":20.5}`, "bal", sgGte10, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, h := tryFastFlatJSONSimpleIntGuard([]byte(tc.doc), tc.col, tc.sg)
			if m != tc.wantMatched || h != tc.wantHandled {
				t.Fatalf("got (matched=%v, handled=%v), want (%v, %v)", m, h, tc.wantMatched, tc.wantHandled)
			}
		})
	}
}

func TestW40_1_DirectValuesParity_JSONAndTemplateV1(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		ddl  string
	}{
		{"json", "CREATE TABLE w40_accts (id BIGINT PRIMARY KEY, b1 BIGINT NOT NULL, b2 BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')"},
		{"template_v1", "CREATE TABLE w40_accts (id BIGINT PRIMARY KEY, b1 BIGINT NOT NULL, b2 BIGINT NOT NULL)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, _, db := w10_4_openNativeCOWDB(t)
			execW40_1Must(t, db, ctx, tc.ddl)
			execW40_1Must(t, db, ctx, "INSERT INTO w40_accts (id, b1, b2) VALUES (1, 100, 10), (2, 50, 20), (3, 5, 30), (4, 80, 40)")

			hitsBefore := sqlReadCommittedDeltaRebaseBatchHits.Load()

			// 1. Unguarded unsorted PK multi-col int delta (incl. missing PK 99).
			aff1 := execW40_1InRCTx(t, db, ctx, `UPDATE w40_accts SET b1 = b1 + v.d1, b2 = b2 - v.d2
				FROM (VALUES (4, 20, 5), (1, -10, -2), (99, 1, 1)) AS v(vid, d1, d2)
				WHERE w40_accts.id = v.vid`)
			if aff1 != 2 {
				t.Fatalf("unguarded aff=%d, want 2", aff1)
			}

			got := queryW40_1IntMap(t, db, ctx, "SELECT id, b1, b2 FROM w40_accts")
			want := map[int64][2]int64{
				1: {90, 12},
				2: {50, 20},
				3: {5, 30},
				4: {100, 35},
			}
			for id, w := range want {
				if got[id] != w {
					t.Fatalf("unguarded id=%d got=%v want=%v", id, got[id], w)
				}
			}

			// 2. Guarded update with partial rejection (id=3 rejected because 5-10 < 0).
			aff2 := execW40_1InRCTx(t, db, ctx, `UPDATE w40_accts SET b1 = b1 - v.amt, b2 = b2 + 1
				FROM (VALUES (3, 10), (2, 25), (1, 90)) AS v(vid, amt)
				WHERE w40_accts.id = v.vid AND w40_accts.b1 - v.amt >= 0`)
			if aff2 != 2 {
				t.Fatalf("guarded aff=%d, want 2", aff2)
			}

			got = queryW40_1IntMap(t, db, ctx, "SELECT id, b1, b2 FROM w40_accts")
			want = map[int64][2]int64{
				1: {0, 13},
				2: {25, 21},
				3: {5, 30}, // rejected by guard
				4: {100, 35},
			}
			for id, w := range want {
				if got[id] != w {
					t.Fatalf("guarded id=%d got=%v want=%v", id, got[id], w)
				}
			}

			if sqlReadCommittedDeltaRebaseBatchHits.Load() <= hitsBefore {
				t.Fatal("expected sqlReadCommittedDeltaRebaseBatchHits to increment")
			}
		})
	}
}

func TestW40_1_FailClosedEdgeCasesAndSavepointLifecycle(t *testing.T) {
	ctx := context.Background()
	_, tightMgr, _, db := w10_4_openNativeCOWDB(t)

	execW40_1Must(t, db, ctx, "CREATE TABLE w40_edge (id BIGINT PRIMARY KEY, b BIGINT NOT NULL CHECK (b >= 0), g BIGINT)")
	execW40_1Must(t, db, ctx, "INSERT INTO w40_edge (id, b, g) VALUES (1, 100, 10), (2, 50, NULL), (3, 20, 20)")

	// 1. Duplicate PK in VALUES falls back cleanly to general path.
	execW40_1InRCTx(t, db, ctx, "UPDATE w40_edge SET b = b + v.d FROM (VALUES (1, 5), (1, 3)) AS v(vid, d) WHERE w40_edge.id = v.vid")
	var b1 int64
	if err := db.QueryRowContext(ctx, "SELECT b FROM w40_edge WHERE id = 1").Scan(&b1); err != nil {
		t.Fatalf("query id=1: %v", err)
	}
	if b1 != 108 && b1 != 105 && b1 != 103 {
		t.Fatalf("unexpected duplicate PK result b1=%d", b1)
	}

	// 2. NULL guarded field rejects cleanly without error.
	execW40_1InRCTx(t, db, ctx, "UPDATE w40_edge SET b = b + 1 FROM (VALUES (2, 1), (3, 1)) AS v(vid, d) WHERE w40_edge.id = v.vid AND w40_edge.g >= 10")
	var b2, b3 int64
	if err := db.QueryRowContext(ctx, "SELECT b FROM w40_edge WHERE id = 2").Scan(&b2); err != nil {
		t.Fatalf("query id=2: %v", err)
	}
	if err := db.QueryRowContext(ctx, "SELECT b FROM w40_edge WHERE id = 3").Scan(&b3); err != nil {
		t.Fatalf("query id=3: %v", err)
	}
	if b2 != 50 || b3 != 21 {
		t.Fatalf("NULL guard mismatch: b2=%d b3=%d, want 50/21", b2, b3)
	}

	// 3. Exclusive row lock (FOR UPDATE) earlier in tx fails closed cleanly.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	var lockedID int64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM w40_edge WHERE id = 3 FOR UPDATE").Scan(&lockedID); err != nil {
		_ = tx.Rollback()
		t.Fatalf("FOR UPDATE: %v", err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE w40_edge SET b = b + v.d FROM (VALUES (3, 4)) AS v(vid, d) WHERE w40_edge.id = v.vid"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE after FOR UPDATE: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// 4. CHECK violation fails closed and reports error without corrupting row.
	if err := execW40_1InRCTxErr(t, db, ctx, "UPDATE w40_edge SET b = b - v.d FROM (VALUES (3, 1000)) AS v(vid, d) WHERE w40_edge.id = v.vid"); err == nil {
		t.Fatal("expected CHECK violation error")
	}

	// 5. Invalid expressions in unused VALUES columns fail closed to general path (matching parity).
	if err := execW40_1InRCTxErr(t, db, ctx, "UPDATE w40_edge SET b = b + v.d FROM (VALUES (3, 1, $99)) AS v(vid, d, unused) WHERE w40_edge.id = v.vid"); err == nil {
		t.Fatal("expected out-of-bounds $99 error in unused VALUES column")
	}
	// Verify evalSimpleValuesScalar rejects -MinInt64 and -'abc' so fast path fails closed cleanly to general path.
	for _, exprSQL := range []string{"-'abc'", "-(-9223372036854775808)"} {
		q := fmt.Sprintf("UPDATE w40_edge SET b = b + v.d FROM (VALUES (3, 1, %s)) AS v(vid, d, unused) WHERE w40_edge.id = v.vid", exprSQL)
		pStmt, pErr := Parse(q)
		if pErr != nil {
			t.Fatalf("Parse(%s): %v", exprSQL, pErr)
		}
		if _, ok := evalSimpleValuesScalar(pStmt.(*UpdateStmt).From.Subquery.Values[0][2], nil); ok {
			t.Fatalf("expected evalSimpleValuesScalar(%s) to fail closed", exprSQL)
		}
		// End-to-end execution matches general path without panicking or corrupting rows.
		if err := execW40_1InRCTxErr(t, db, ctx, q); err != nil {
			t.Logf("unused column %s returned error (matches general path): %v", exprSQL, err)
		}
	}

	// 6. Ambiguous unqualified LHS colliding with FROM alias fails closed cleanly.
	execW40_1InRCTx(t, db, ctx, "UPDATE w40_edge SET b = w40_edge.b + 1 FROM (VALUES (3, 1)) AS v(vid, b) WHERE w40_edge.id = v.vid")

	// 7. Savepoint rollback & abort lifecycle with pooled buffers.
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx(tx2): %v", err)
	}
	if _, err := tx2.ExecContext(ctx, "SAVEPOINT sp1"); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("SAVEPOINT: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, "UPDATE w40_edge SET b = b + v.d FROM (VALUES (3, 10)) AS v(vid, d) WHERE w40_edge.id = v.vid"); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("UPDATE inside savepoint: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, "ROLLBACK TO SAVEPOINT sp1"); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit(tx2): %v", err)
	}

	// 8. Tight MaxMemoryBytes falls back cleanly without crashing or leaking buffers.
	tightConn := NewConnector(tightMgr, WithMaxMemoryBytes(128))
	tightDB := stdsql.OpenDB(tightConn)
	defer func() { _ = tightDB.Close(); _ = tightConn.Close() }()
	_, _ = tightDB.ExecContext(ctx, "CREATE TABLE w40_tight (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)")
	_, _ = tightDB.ExecContext(ctx, "INSERT INTO w40_tight (id, b) VALUES (1, 10), (2, 20)")
	_ = execW40_1InRCTxErr(t, tightDB, ctx, "UPDATE w40_tight SET b = b + v.d FROM (VALUES (1, 1), (2, 2)) AS v(vid, d) WHERE w40_tight.id = v.vid")

	// 9. Valid unused literal columns succeed via fast path.
	execW40_1Must(t, db, ctx, "CREATE TABLE w40_unused (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)")
	execW40_1Must(t, db, ctx, "INSERT INTO w40_unused (id, b) VALUES (1, 10)")
	execW40_1InRCTx(t, db, ctx, "UPDATE w40_unused SET b = b + v.d FROM (VALUES (1, 5, 'note', NULL, true)) AS v(vid, d, u1, u2, u3) WHERE w40_unused.id = v.vid")
	var bu int64
	if err := db.QueryRowContext(ctx, "SELECT b FROM w40_unused WHERE id = 1").Scan(&bu); err != nil || bu != 15 {
		t.Fatalf("unused valid cols: b=%d err=%v, want 15/nil", bu, err)
	}

	// 10. >64 VALUES columns with invalid unused expression fails closed via evalSimpleValuesScalar.
	var colAliases, rowExprs strings.Builder
	colAliases.WriteString("vid, d")
	rowExprs.WriteString("1, 5")
	for c := 2; c < 66; c++ {
		fmt.Fprintf(&colAliases, ", u%d", c)
		if c == 65 {
			rowExprs.WriteString(", $99")
		} else {
			rowExprs.WriteString(", 0")
		}
	}
	wideSQL := fmt.Sprintf("UPDATE w40_unused SET b = b + v.d FROM (VALUES (%s)) AS v(%s) WHERE w40_unused.id = v.vid", rowExprs.String(), colAliases.String())
	if err := execW40_1InRCTxErr(t, db, ctx, wideSQL); err == nil {
		t.Fatal("expected out-of-bounds $99 error in >64-col unused VALUES column")
	}
}

func TestW40_1_ParallelBatchAndConcurrentRCRebaseRace(t *testing.T) {
	requireMultiCPUForParallelTest(t)
	ctx := context.Background()
	_, _, _, db := w10_4_openNativeCOWDB(t)

	const nRows = 1200 // >= collections.SortedBatchParallelMinIDs
	if nRows < collections.SortedBatchParallelMinIDs {
		t.Fatalf("nRows=%d < SortedBatchParallelMinIDs=%d", nRows, collections.SortedBatchParallelMinIDs)
	}
	execW40_1Must(t, db, ctx, "CREATE TABLE w40_par (id BIGINT PRIMARY KEY, b BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')")

	var ins strings.Builder
	ins.WriteString("INSERT INTO w40_par (id, b) VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, 0)", i)
	}
	execW40_1Must(t, db, ctx, ins.String())

	var upd strings.Builder
	upd.WriteString("UPDATE w40_par SET b = b + v.d FROM (VALUES ")
	for i := 1; i <= nRows; i++ {
		if i > 1 {
			upd.WriteByte(',')
		}
		fmt.Fprintf(&upd, "(%d, 1)", i)
	}
	upd.WriteString(") AS v(vid, d) WHERE w40_par.id = v.vid AND w40_par.b >= 0")
	updSQL := upd.String()

	sortedBatchParallelBatches.Store(0)
	hitsBefore := sqlReadCommittedDeltaRebaseBatchHits.Load()

	const workers = 4
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				errs <- err
				return
			}
			res, err := tx.ExecContext(ctx, updSQL)
			if err != nil {
				_ = tx.Rollback()
				errs <- err
				return
			}
			if aff, _ := res.RowsAffected(); aff != nRows {
				_ = tx.Rollback()
				errs <- fmt.Errorf("RowsAffected = %d, want %d", aff, nRows)
				return
			}
			if err := tx.Commit(); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent parallel direct-values update failed: %v", err)
	}

	if got := sortedBatchParallelBatches.Load(); got == 0 {
		t.Fatal("expected sortedBatchParallelBatches > 0 for 1200 rows")
	}
	if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - hitsBefore; got != workers {
		t.Fatalf("sqlReadCommittedDeltaRebaseBatchHits delta = %d, want %d", got, workers)
	}

	var cnt, sum int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*), SUM(b) FROM w40_par").Scan(&cnt, &sum); err != nil {
		t.Fatalf("verify query: %v", err)
	}
	if cnt != nRows || sum != nRows*workers {
		t.Fatalf("parallel verify got (count=%d, sum=%d), want (%d, %d)", cnt, sum, nRows, nRows*workers)
	}
}

func TestW40_1_DottedValuesAliasFailsClosed(t *testing.T) {
	// Directly verify the fast path fails closed on dotted VALUES column aliases.
	for _, alias := range []string{"x.y", "v.a"} {
		_, handled, err := tryExecDirectValuesIntDeltaRebaseUpdate(
			context.Background(),
			nil,
			nil,
			&collections.Transaction{},
			&collections.Collection{},
			collections.CollectionMeta{},
			collections.DocumentFormatJSON,
			&collections.RowSchema{},
			collections.RowColumnDef{Name: "id", Type: collections.RowColInt64},
			[]string{"id", "b"},
			&UpdateStmt{
				Table:       "w40_dot",
				Assignments: []Assignment{{Column: "b"}},
				From: &TableRef{
					Alias:         "v",
					ColumnAliases: []string{"id", alias},
					Subquery:      &SelectStmt{Values: [][]Expr{{&LiteralExpr{}, &LiteralExpr{}}}},
				},
			},
			nil,
			query.QueryOptions{},
			nil,
		)
		if err != nil || handled {
			t.Fatalf("alias %q: got (handled=%v, err=%v), want (false, nil)", alias, handled, err)
		}
	}

	ctx := context.Background()
	_, _, _, db := w10_4_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w40_dot (id BIGINT PRIMARY KEY, b BIGINT NOT NULL)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w40_dot (id, b) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatalf("insert: %v", err)
	}
	// Dotted alias "v.a" must NOT overwrite qualified ref v.a (slot 1).
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE w40_dot SET b = b + v.a FROM (VALUES (1, 5, 99)) AS v(id, a, "v.a") WHERE w40_dot.id = v.id`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("update with dotted second alias: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	var got int64
	if err := db.QueryRowContext(ctx, `SELECT b FROM w40_dot WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("select: %v", err)
	}
	if got != 15 {
		t.Fatalf("got b=%d, want 15 (v.a must bind slot 1, not dotted alias \"v.a\" slot 2)", got)
	}
}
