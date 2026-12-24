package sql

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"testing"

	"treedb.dev/query"
)

func TestValuesSlabAndMultiDMLFastPathCorrectness(t *testing.T) {
	db, err := sql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE vals_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	for i := 1; i <= 32; i++ {
		if _, err := db.Exec(`INSERT INTO vals_acct (id, balance, label) VALUES ($1, $2, $3)`, i, 1000, fmt.Sprintf("a%d", i)); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	// 1. Negative/positive literals, NULL, strings, floats, and $param in VALUES.
	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	res, err := tx.Exec(`UPDATE vals_acct SET balance = balance + v.delta, label = v.lbl FROM (VALUES (1, -250, 'neg'), (2, +150, 'pos'), (3, $1, NULL)) AS v(id, delta, lbl) WHERE vals_acct.id = v.id`, int64(-100))
	if err != nil {
		t.Fatalf("update from values: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 3 {
		t.Fatalf("rows affected = %d, want 3", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	checkBal := func(id int64, want int64) {
		t.Helper()
		var got int64
		if err := db.QueryRow(`SELECT balance FROM vals_acct WHERE id = $1`, id).Scan(&got); err != nil {
			t.Fatalf("select %d: %v", id, err)
		}
		if got != want {
			t.Fatalf("id=%d balance=%d, want %d", id, got, want)
		}
	}
	checkBal(1, 750)
	checkBal(2, 1150)
	checkBal(3, 900)

	// 2. Duplicate keys in VALUES preserve PostgreSQL first-match semantics.
	if _, err := db.Exec(`UPDATE vals_acct SET balance = balance + v.delta FROM (VALUES (4, 10), (4, 999)) AS v(id, delta) WHERE vals_acct.id = v.id`); err != nil {
		t.Fatalf("duplicate keys update: %v", err)
	}
	checkBal(4, 1010)

	// 3. Residual WHERE predicate is still enforced (not elided by exactWhereOnly).
	if _, err := db.Exec(`UPDATE vals_acct SET balance = balance + v.delta FROM (VALUES (5, 100), (6, 100)) AS v(id, delta) WHERE vals_acct.id = v.id AND vals_acct.id > 5`); err != nil {
		t.Fatalf("residual where update: %v", err)
	}
	checkBal(5, 1000)
	checkBal(6, 1100)

	// 4. Complex expression fallback inside VALUES (e.g. arithmetic expression).
	if _, err := db.Exec(`UPDATE vals_acct SET balance = balance + v.delta FROM (VALUES (7, 10 * 5)) AS v(id, delta) WHERE vals_acct.id = v.id`); err != nil {
		t.Fatalf("expr fallback update: %v", err)
	}
	checkBal(7, 1050)

	// 5. CTE immutability: CTE backed by VALUES referenced twice must not be mutated.
	rows, err := db.Query(`WITH deltas(id, delta) AS (VALUES (8, 25), (9, -25)) SELECT a.id, a.delta + b.delta FROM deltas a JOIN deltas b ON a.id = b.id ORDER BY a.id`)
	if err != nil {
		t.Fatalf("cte self-join query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	wantPairs := [][2]int64{{8, 50}, {9, -50}}
	idx := 0
	for rows.Next() {
		var id, sum int64
		if err := rows.Scan(&id, &sum); err != nil {
			t.Fatalf("scan cte row: %v", err)
		}
		if idx >= len(wantPairs) || id != wantPairs[idx][0] || sum != wantPairs[idx][1] {
			t.Fatalf("cte row %d = (%d,%d), want %v", idx, id, sum, wantPairs)
		}
		idx++
	}
	if idx != len(wantPairs) {
		t.Fatalf("cte row count = %d, want %d", idx, len(wantPairs))
	}
	if _, err := db.Exec(`UPDATE vals_acct SET balance = balance + d.delta FROM (WITH deltas(id, delta) AS (VALUES (8, 25), (9, -25)) SELECT id, delta FROM deltas) AS d WHERE vals_acct.id = d.id`); err != nil {
		t.Fatalf("cte subquery update: %v", err)
	}
	checkBal(8, 1025)
	checkBal(9, 975)

	// 6. Unqualified _id and _doc column shadowing in FROM VALUES must NOT elide WHERE
	// (unqualified _id/_doc resolve to target table's synthetic _id/_doc columns).
	resShadowID, err := db.Exec(`UPDATE vals_acct SET balance = balance + v.d FROM (VALUES (1, 50)) AS v(_id, d) WHERE vals_acct.id = _id`)
	if err != nil {
		t.Fatalf("shadow _id update: %v", err)
	}
	if n, _ := resShadowID.RowsAffected(); n != 0 {
		t.Fatalf("shadow _id rows affected = %d, want 0", n)
	}
	checkBal(1, 750)
	resShadowDoc, err := db.Exec(`UPDATE vals_acct SET balance = balance + v.d FROM (VALUES (1, 50)) AS v(_doc, d) WHERE vals_acct.id = _doc`)
	if err != nil {
		t.Fatalf("shadow _doc update: %v", err)
	}
	if n, _ := resShadowDoc.RowsAffected(); n != 0 {
		t.Fatalf("shadow _doc rows affected = %d, want 0", n)
	}
	checkBal(1, 750)
	resShadowQualified, err := db.Exec(`UPDATE vals_acct SET balance = balance + v.d FROM (VALUES (1, 50)) AS v("vals_acct.balance", d) WHERE vals_acct.id = "vals_acct.balance"`)
	if err != nil {
		t.Fatalf("shadow qualified-name update: %v", err)
	}
	if n, _ := resShadowQualified.RowsAffected(); n != 0 {
		t.Fatalf("shadow qualified-name rows affected = %d, want 0", n)
	}
	checkBal(1, 750)
	resShadowDottedQual, err := db.Exec(`UPDATE vals_acct AS "v.x" SET balance = balance + v.d FROM (VALUES (1, 50)) AS v("x.balance", d) WHERE "v.x".id = v."x.balance"`)
	if err != nil {
		t.Fatalf("shadow dotted-qualified update: %v", err)
	}
	if n, _ := resShadowDottedQual.RowsAffected(); n != 0 {
		t.Fatalf("shadow dotted-qualified rows affected = %d, want 0", n)
	}
	checkBal(1, 750)

	// 7. Float literals (including -0.0) and boolean literals in VALUES.
	rowsLit, err := db.Query(`SELECT a, b, c, d FROM (VALUES (-0.0, 1.25, -2.5, true), (0.0, -3.5, 4.0, false)) AS v(a, b, c, d)`)
	if err != nil {
		t.Fatalf("float/bool values query: %v", err)
	}
	defer func() { _ = rowsLit.Close() }()
	var gotLitCount int
	for rowsLit.Next() {
		var a, b, c float64
		var d bool
		if err := rowsLit.Scan(&a, &b, &c, &d); err != nil {
			t.Fatalf("scan float/bool row: %v", err)
		}
		if gotLitCount == 0 {
			if !math.Signbit(a) || b != 1.25 || c != -2.5 || !d {
				t.Fatalf("row 0 = (%v sign=%v, %v, %v, %v)", a, math.Signbit(a), b, c, d)
			}
		} else if gotLitCount == 1 {
			if math.Signbit(a) || b != -3.5 || c != 4.0 || d {
				t.Fatalf("row 1 = (%v sign=%v, %v, %v, %v)", a, math.Signbit(a), b, c, d)
			}
		}
		gotLitCount++
	}
	if gotLitCount != 2 {
		t.Fatalf("float/bool row count = %d, want 2", gotLitCount)
	}

	// 8. -math.MinInt64, AsPGArray, out-of-bounds $param, vector $param fallback guards, and memBudget enforcement.
	negMin := &UnaryExpr{Op: query.OpNeg, Child: &LiteralExpr{Val: query.Int64Value(math.MinInt64)}}
	if _, ok := evalSimpleValuesScalar(negMin, nil); ok {
		t.Fatalf("expected evalSimpleValuesScalar(-MinInt64) to fall back (ok=false)")
	}
	arrLit := &LiteralExpr{Val: query.StringValue("{1,2}"), AsPGArray: true}
	if _, ok := evalSimpleValuesScalar(arrLit, nil); ok {
		t.Fatalf("expected evalSimpleValuesScalar(AsPGArray) to fall back (ok=false)")
	}
	if _, ok := evalSimpleValuesScalar(&ParamExpr{Index: -1}, []ParamValue{{Val: query.Int64Value(1)}}); ok {
		t.Fatalf("expected evalSimpleValuesScalar(Index=-1) to fall back (ok=false)")
	}
	if _, ok := evalSimpleValuesScalar(&ParamExpr{Index: 2}, []ParamValue{{Val: query.Int64Value(1)}}); ok {
		t.Fatalf("expected evalSimpleValuesScalar(Index=2) to fall back (ok=false)")
	}
	if _, ok := evalSimpleValuesScalar(&ParamExpr{Index: 0}, []ParamValue{{IsVec: true}}); ok {
		t.Fatalf("expected evalSimpleValuesScalar(IsVec) to fall back (ok=false)")
	}
	budgetStmt, err := Parse(`VALUES (1, 2), (3, 4), (5, 6), (7, 8)`)
	if err != nil {
		t.Fatalf("parse budget values: %v", err)
	}
	budgetEC := &extendedExecCtx{
		ctx:    context.Background(),
		budget: &memBudget{limit: 64},
	}
	if _, err := budgetEC.evalValuesList(budgetStmt.(*SelectStmt), nil); err == nil {
		t.Fatalf("expected evalValuesList to fail under tight memBudget")
	}
}

func TestMemBudgetCanPreallocSlabBounds(t *testing.T) {
	var nilBudget *memBudget
	if !nilBudget.canPreallocBytes(10, 4, 80) {
		t.Fatalf("nil budget should allow bounded slab")
	}
	if nilBudget.canPreallocBytes(0, 4, 80) || nilBudget.canPreallocBytes(10, 0, 80) || nilBudget.canPreallocBytes(10, 4, 0) {
		t.Fatalf("non-positive dimensions must return false")
	}
	if nilBudget.canPreallocBytes((1<<24)+1, 1, 80) {
		t.Fatalf("cell count above 1<<24 cap must return false")
	}
	if (&memBudget{limit: 0}).canPreallocBytes(10, 4, 80) != true {
		t.Fatalf("limit <= 0 should allow bounded slab")
	}
	if (&memBudget{used: 100, limit: 50}).canPreallocBytes(1, 1, 8) {
		t.Fatalf("used > limit must return false")
	}
	if (&memBudget{used: 0, limit: math.MaxInt64}).canPreallocBytes(1000, 1000, math.MaxInt64/100) {
		t.Fatalf("cells*elemBytes overflow must return false")
	}
	if !(&memBudget{used: 20, limit: 100}).canPreallocBytes(2, 4, 10) {
		t.Fatalf("exact boundary used == limit - est must return true")
	}
	if (&memBudget{used: 21, limit: 100}).canPreallocBytes(2, 4, 10) {
		t.Fatalf("1 byte over boundary must return false")
	}
	if (&memBudget{used: 0, limit: 100}).canPreallocUpdateOpsSlab(1, 1) {
		t.Fatalf("update op slab larger than limit must return false")
	}
	if !(&memBudget{used: 0, limit: 4096}).canPreallocValuesSlab(2, 4) {
		t.Fatalf("small values slab within budget must return true")
	}
}

func buildValuesUpdateSQLForBench(n int) string {
	var b strings.Builder
	b.WriteString("UPDATE bench_vals SET balance = balance + v.delta FROM (VALUES ")
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		delta := int64((i % 100) + 1)
		if i%2 == 0 {
			delta = -delta
		}
		fmt.Fprintf(&b, "(%d,%d)", i, delta)
	}
	b.WriteString(") AS v(id, delta) WHERE bench_vals.id = v.id")
	return b.String()
}

func BenchmarkEvalValuesList_1024(b *testing.B) {
	var sb strings.Builder
	sb.WriteString("VALUES ")
	for i := 1; i <= 1024; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d,%d)", i, i%100-50)
	}
	stmt, err := Parse(sb.String())
	if err != nil {
		b.Fatalf("parse: %v", err)
	}
	sel := stmt.(*SelectStmt)
	ec := &extendedExecCtx{ctx: context.Background()}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl, err := ec.evalValuesList(sel, nil)
		if err != nil || len(tbl.rows) != 1024 {
			b.Fatalf("evalValuesList: len=%d err=%v", len(tbl.rows), err)
		}
	}
}

func BenchmarkUpdateFromValuesJoin_1024(b *testing.B) {
	db, err := sql.Open("treedb", b.TempDir())
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(`CREATE TABLE bench_vals (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("create: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatalf("begin seed: %v", err)
	}
	var ins strings.Builder
	ins.WriteString("INSERT INTO bench_vals (id, balance) VALUES ")
	for i := 1; i <= 2048; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, 1000000)", i)
	}
	if _, err := tx.Exec(ins.String()); err != nil {
		b.Fatalf("seed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("commit seed: %v", err)
	}
	q := buildValuesUpdateSQLForBench(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		if _, err := tx.Exec(q); err != nil {
			b.Fatalf("exec: %v", err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("commit: %v", err)
		}
	}
}
