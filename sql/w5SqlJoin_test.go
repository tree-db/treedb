package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"math"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

type opaqueTestExpr struct{}

func (*opaqueTestExpr) exprNode() {}

func TestW5SqlJoin_ParserChunkSlabs(t *testing.T) {
	t.Run("small_and_negative_literals_and_params", func(t *testing.T) {
		stmt, err := ParseUncached(`SELECT 1, -42, -3.14, -0.0, -9223372036854775808, true, false, NULL, 'hi', $1, $2, NOT flag, ~bits FROM t WHERE a IS NULL AND b IS NOT NULL`)
		if err != nil {
			t.Fatalf("ParseUncached: %v", err)
		}
		sel := stmt.(*SelectStmt)
		if len(sel.Select) != 13 {
			t.Fatalf("select items = %d, want 13", len(sel.Select))
		}
		if got := sel.Select[0].Expr.(*LiteralExpr).Val.I64; got != 1 {
			t.Fatalf("item 0 = %d, want 1", got)
		}
		if got := sel.Select[1].Expr.(*LiteralExpr).Val.I64; got != -42 {
			t.Fatalf("item 1 = %d, want -42", got)
		}
		if got := sel.Select[2].Expr.(*LiteralExpr).Val.F64; got != -3.14 {
			t.Fatalf("item 2 = %v, want -3.14", got)
		}
		negZero := sel.Select[3].Expr.(*LiteralExpr).Val.F64
		if negZero != 0 || !math.Signbit(negZero) {
			t.Fatalf("item 3 = %v (signbit=%v), want -0.0", negZero, math.Signbit(negZero))
		}
		if got := sel.Select[4].Expr.(*LiteralExpr).Val.I64; got != math.MinInt64 {
			t.Fatalf("item 4 = %d, want MinInt64", got)
		}
		if got := sel.Select[5].Expr.(*LiteralExpr).Val; got.Kind != query.KindBool || !got.Bool {
			t.Fatalf("item 5 = %+v, want true", got)
		}
		if got := sel.Select[6].Expr.(*LiteralExpr).Val; got.Kind != query.KindBool || got.Bool {
			t.Fatalf("item 6 = %+v, want false", got)
		}
		if got := sel.Select[7].Expr.(*LiteralExpr).Val; got.Kind != query.KindNull {
			t.Fatalf("item 7 = %+v, want NULL", got)
		}
		if got := sel.Select[8].Expr.(*LiteralExpr).Val.AsString(); got != "hi" {
			t.Fatalf("item 8 = %q, want hi", got)
		}
		if got := sel.Select[9].Expr.(*ParamExpr).Index; got != 0 {
			t.Fatalf("item 9 param = %d, want 0", got)
		}
		if got := sel.Select[10].Expr.(*ParamExpr).Index; got != 1 {
			t.Fatalf("item 10 param = %d, want 1", got)
		}
		if got := sel.Select[11].Expr.(*UnaryExpr).Op; got != query.OpNot {
			t.Fatalf("item 11 op = %v, want OpNot", got)
		}
		if got := sel.Select[12].Expr.(*UnaryExpr).Op; got != query.OpBitNot {
			t.Fatalf("item 12 op = %v, want OpBitNot", got)
		}
	})

	t.Run("negative_minint64_and_uint64_edge_cases", func(t *testing.T) {
		stmt, err := ParseUncached(`SELECT -450, -(-1), -9223372036854775808, -(9223372036854775808), - +9223372036854775808, -(-9223372036854775808)`)
		if err != nil {
			t.Fatalf("ParseUncached minint64 edge cases: %v", err)
		}
		sel := stmt.(*SelectStmt)
		if len(sel.Select) != 6 {
			t.Fatalf("select items = %d, want 6", len(sel.Select))
		}
		v0 := sel.Select[0].Expr.(*LiteralExpr).Val
		if v0.Kind != query.KindInt64 || v0.I64 != -450 {
			t.Fatalf("-450 = %+v, want Int64(-450)", v0)
		}
		// Safely negatable Int64 literal through parens & nested signs folds in place (preserving ORDER BY/GROUP BY ordinals).
		v1 := sel.Select[1].Expr.(*LiteralExpr).Val
		if v1.Kind != query.KindInt64 || v1.I64 != 1 {
			t.Fatalf("-(-1) = %+v, want Int64(1)", v1)
		}
		v2 := sel.Select[2].Expr.(*LiteralExpr).Val
		if v2.Kind != query.KindInt64 || v2.I64 != math.MinInt64 {
			t.Fatalf("-9223372036854775808 = %+v, want Int64(MinInt64)", v2)
		}
		v3 := sel.Select[3].Expr.(*LiteralExpr).Val
		if v3.Kind != query.KindInt64 || v3.I64 != math.MinInt64 {
			t.Fatalf("-(9223372036854775808) = %+v, want Int64(MinInt64)", v3)
		}
		v4 := sel.Select[4].Expr.(*LiteralExpr).Val
		if v4.Kind != query.KindInt64 || v4.I64 != math.MinInt64 {
			t.Fatalf("- +9223372036854775808 = %+v, want Int64(MinInt64)", v4)
		}
		// -(-9223372036854775808) must NOT wrap int64 back to MinInt64.
		u5, ok := sel.Select[5].Expr.(*UnaryExpr)
		if !ok || u5.Op != query.OpNeg {
			t.Fatalf("-(-9223372036854775808) = %T (%+v), want *UnaryExpr{OpNeg}", sel.Select[5].Expr, sel.Select[5].Expr)
		}
		lit5 := u5.Child.(*LiteralExpr).Val
		if lit5.Kind != query.KindInt64 || lit5.I64 != math.MinInt64 {
			t.Fatalf("-(-9223372036854775808) child = %+v, want Int64(MinInt64)", lit5)
		}
	})

	t.Run("large_values_4096_rows_pointer_stability", func(t *testing.T) {
		const nRows = 4096
		var sb strings.Builder
		sb.WriteString("VALUES ")
		for i := 0; i < nRows; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			delta := int64(i + 1)
			if i%2 == 1 {
				delta = -delta
			}
			fmt.Fprintf(&sb, "(%d, %d)", i+1, delta)
		}
		stmt, err := ParseUncached(sb.String())
		if err != nil {
			t.Fatalf("ParseUncached 4096 rows: %v", err)
		}
		sel := stmt.(*SelectStmt)
		if len(sel.Values) != nRows {
			t.Fatalf("values rows = %d, want %d", len(sel.Values), nRows)
		}
		seenPtrs := make(map[*LiteralExpr]struct{}, nRows*2)
		for i, row := range sel.Values {
			idLit := row[0].(*LiteralExpr)
			deltaLit := row[1].(*LiteralExpr)
			wantID := int64(i + 1)
			wantDelta := int64(i + 1)
			if i%2 == 1 {
				wantDelta = -wantDelta
			}
			if idLit.Val.Kind != query.KindInt64 || idLit.Val.I64 != wantID {
				t.Fatalf("row %d id = %+v, want %d", i, idLit.Val, wantID)
			}
			if deltaLit.Val.Kind != query.KindInt64 || deltaLit.Val.I64 != wantDelta {
				t.Fatalf("row %d delta = %+v, want %d", i, deltaLit.Val, wantDelta)
			}
			if expected := smallIntLiteral(wantID); expected != nil {
				if idLit != expected {
					t.Fatalf("row %d id=%d did not use interned LiteralExpr", i, wantID)
				}
			} else {
				if _, dup := seenPtrs[idLit]; dup {
					t.Fatalf("row %d reused id LiteralExpr pointer", i)
				}
				seenPtrs[idLit] = struct{}{}
			}
			if expected := smallIntLiteral(wantDelta); expected != nil {
				if deltaLit != expected {
					t.Fatalf("row %d delta=%d did not use interned LiteralExpr", i, wantDelta)
				}
			} else {
				if _, dup := seenPtrs[deltaLit]; dup {
					t.Fatalf("row %d reused delta LiteralExpr pointer", i)
				}
				seenPtrs[deltaLit] = struct{}{}
			}
		}
	})

	t.Run("many_params_q_and_n_across_chunks", func(t *testing.T) {
		const nParams = 400
		var qParts, nParts []string
		for i := 1; i <= nParams; i++ {
			qParts = append(qParts, "?")
			nParts = append(nParts, fmt.Sprintf("$%d", i))
		}
		qStmt, err := ParseUncached("SELECT " + strings.Join(qParts, ", "))
		if err != nil {
			t.Fatalf("ParseUncached '?' params: %v", err)
		}
		qSel := qStmt.(*SelectStmt)
		for i := 0; i < nParams; i++ {
			if got := qSel.Select[i].Expr.(*ParamExpr).Index; got != i {
				t.Fatalf("q param %d index = %d", i, got)
			}
		}
		nStmt, err := ParseUncached("SELECT " + strings.Join(nParts, ", "))
		if err != nil {
			t.Fatalf("ParseUncached '$N' params: %v", err)
		}
		nSel := nStmt.(*SelectStmt)
		for i := 0; i < nParams; i++ {
			if got := nSel.Select[i].Expr.(*ParamExpr).Index; got != i {
				t.Fatalf("n param %d index = %d", i, got)
			}
		}
	})

	t.Run("parse_cache_reuse_isolation", func(t *testing.T) {
		cache := NewParseCache(8)
		q1 := "VALUES (1, -10), (2, 20)"
		q2 := "VALUES (99, -999), (100, 1000)"
		s1a, err := cache.Parse(q1)
		if err != nil {
			t.Fatalf("cache.Parse q1: %v", err)
		}
		s2, err := cache.Parse(q2)
		if err != nil {
			t.Fatalf("cache.Parse q2: %v", err)
		}
		s1b, err := cache.Parse(q1)
		if err != nil {
			t.Fatalf("cache.Parse q1 hit: %v", err)
		}
		if s1a != s1b {
			t.Fatalf("expected ParseCache hit to return identical cached Stmt")
		}
		if got := s1b.(*SelectStmt).Values[0][1].(*LiteralExpr).Val.I64; got != -10 {
			t.Fatalf("q1 cached value corrupted: got %d, want -10", got)
		}
		if got := s2.(*SelectStmt).Values[0][1].(*LiteralExpr).Val.I64; got != -999 {
			t.Fatalf("q2 cached value corrupted: got %d, want -999", got)
		}
	})
}

func TestW5SqlJoin_FoldedNegIntOrderByGroupBy(t *testing.T) {
	db, _, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE ord_grp (id BIGINT PRIMARY KEY, grp TEXT, val BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ord_grp (id, grp, val) VALUES (1, 'b', 30), (2, 'a', 10), (3, 'b', 20), (4, 'a', 40)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// ORDER BY -(-1) must sort by positional column 1 (val), NOT by a constant!
	rows, err := db.QueryContext(ctx, `SELECT val, id FROM ord_grp ORDER BY -(-1)`)
	if err != nil {
		t.Fatalf("ORDER BY -(-1): %v", err)
	}
	var gotVals []int64
	for rows.Next() {
		var v, id int64
		if err := rows.Scan(&v, &id); err != nil {
			t.Fatalf("scan ORDER BY row: %v", err)
		}
		gotVals = append(gotVals, v)
	}
	_ = rows.Close()
	wantVals := []int64{10, 20, 30, 40}
	if len(gotVals) != len(wantVals) {
		t.Fatalf("ORDER BY -(-1) len = %d, want %d", len(gotVals), len(wantVals))
	}
	for i := range wantVals {
		if gotVals[i] != wantVals[i] {
			t.Fatalf("ORDER BY -(-1) got %v, want %v", gotVals, wantVals)
		}
	}

	// GROUP BY -(-1) must group by positional column 1 (grp)!
	gRows, err := db.QueryContext(ctx, `SELECT grp, SUM(val) FROM ord_grp GROUP BY -(-1) ORDER BY -(-1)`)
	if err != nil {
		t.Fatalf("GROUP BY -(-1): %v", err)
	}
	type grpSum struct {
		grp string
		sum int64
	}
	var gotGroups []grpSum
	for gRows.Next() {
		var gs grpSum
		if err := gRows.Scan(&gs.grp, &gs.sum); err != nil {
			t.Fatalf("scan GROUP BY row: %v", err)
		}
		gotGroups = append(gotGroups, gs)
	}
	_ = gRows.Close()
	if len(gotGroups) != 2 || gotGroups[0] != (grpSum{"a", 50}) || gotGroups[1] != (grpSum{"b", 50}) {
		t.Fatalf("GROUP BY -(-1) got %+v, want [{a 50} {b 50}]", gotGroups)
	}

	// Execution parity for -(9223372036854775808) and - +9223372036854775808.
	var m1, m2 int64
	if err := db.QueryRowContext(ctx, `SELECT -(9223372036854775808), - +9223372036854775808`).Scan(&m1, &m2); err != nil {
		t.Fatalf("SELECT minint64 parity: %v", err)
	}
	if m1 != math.MinInt64 || m2 != math.MinInt64 {
		t.Fatalf("minint64 parity = (%d, %d), want (%d, %d)", m1, m2, math.MinInt64, math.MinInt64)
	}
}

func TestW5SqlJoin_SelectivePointLookupAndResidualJoin(t *testing.T) {
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE sel_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var ins strings.Builder
	ins.WriteString("INSERT INTO sel_acct (id, balance) VALUES ")
	for i := 1; i <= 100; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, %d)", i, i*10)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	col, err := conn.mgr.OpenCollection("sel_acct")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// 1. Point lookup with 500 missing IDs returns 0 rows cleanly.
	missingIDs := make([][]byte, 500)
	for i := range missingIDs {
		missingIDs[i] = encodeInt64PKID(int64(10000 + i))
	}
	emptyTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "sel_acct", "sel_acct", missingIDs, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("load missing IDs: %v", err)
	}
	if len(emptyTbl.rows) != 0 {
		t.Fatalf("expected 0 rows for missing IDs, got %d", len(emptyTbl.rows))
	}

	// 2. Point lookup with 500 missing IDs + 1 existing ID returns exactly 1 row
	//    and retains only a key-sized copy (not a 4 KiB chunk).
	mixedIDs := append(append([][]byte(nil), missingIDs...), encodeInt64PKID(42))
	oneTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "sel_acct", "sel_acct", mixedIDs, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("load mixed IDs: %v", err)
	}
	if len(oneTbl.rows) != 1 || oneTbl.rows[0][oneTbl.colIndex["id"]].I64 != 42 {
		t.Fatalf("expected 1 row (id=42), got %d", len(oneTbl.rows))
	}
	if idBytes := oneTbl.rows[0][oneTbl.colIndex["_id"]].Bytes; cap(idBytes) > 64 {
		t.Fatalf("single matched _id retained oversized backing array: len=%d cap=%d", len(idBytes), cap(idBytes))
	}

	// 3. Selective residual-predicate UPDATE FROM (VALUES ...) over 100 existing PKs:
	//    (a) 0 matches (all rejected by residual WHERE)
	//    (b) 1 match
	//    (c) 40 matches (crosses on-demand residual chunk boundary 16 -> 64)
	var valsBuilder strings.Builder
	for i := 1; i <= 100; i++ {
		if i > 1 {
			valsBuilder.WriteByte(',')
		}
		fmt.Fprintf(&valsBuilder, "(%d, 5)", i)
	}
	valsClause := valsBuilder.String()

	res0, err := db.ExecContext(ctx, fmt.Sprintf(`UPDATE sel_acct SET balance = balance + v.d FROM (VALUES %s) AS v(id, d) WHERE sel_acct.id = v.id AND sel_acct.balance < 0`, valsClause))
	if err != nil {
		t.Fatalf("0-match residual UPDATE: %v", err)
	}
	if n, _ := res0.RowsAffected(); n != 0 {
		t.Fatalf("0-match residual rows affected = %d, want 0", n)
	}

	res1, err := db.ExecContext(ctx, fmt.Sprintf(`UPDATE sel_acct SET balance = balance + v.d FROM (VALUES %s) AS v(id, d) WHERE sel_acct.id = v.id AND sel_acct.id = 50`, valsClause))
	if err != nil {
		t.Fatalf("1-match residual UPDATE: %v", err)
	}
	if n, _ := res1.RowsAffected(); n != 1 {
		t.Fatalf("1-match residual rows affected = %d, want 1", n)
	}

	res40, err := db.ExecContext(ctx, fmt.Sprintf(`UPDATE sel_acct SET balance = balance + v.d FROM (VALUES %s) AS v(id, d) WHERE sel_acct.id = v.id AND sel_acct.id <= 40`, valsClause))
	if err != nil {
		t.Fatalf("40-match residual UPDATE: %v", err)
	}
	if n, _ := res40.RowsAffected(); n != 40 {
		t.Fatalf("40-match residual rows affected = %d, want 40", n)
	}
	var b1, b40, b41, b50 int64
	_ = db.QueryRowContext(ctx, `SELECT balance FROM sel_acct WHERE id = 1`).Scan(&b1)
	_ = db.QueryRowContext(ctx, `SELECT balance FROM sel_acct WHERE id = 40`).Scan(&b40)
	_ = db.QueryRowContext(ctx, `SELECT balance FROM sel_acct WHERE id = 41`).Scan(&b41)
	_ = db.QueryRowContext(ctx, `SELECT balance FROM sel_acct WHERE id = 50`).Scan(&b50)
	if b1 != 15 || b40 != 405 || b41 != 410 || b50 != 505 {
		t.Fatalf("post-residual balances = (id1=%d, id40=%d, id41=%d, id50=%d), want (15, 405, 410, 505)", b1, b40, b41, b50)
	}
}

func TestW5SqlJoin_EncodePKOrderedUint64FloatSaturation(t *testing.T) {
	floatPK := collections.RowColumnDef{Name: "id", Type: collections.RowColFloat64, PrimaryKey: true}
	if _, ok := encodePKOrderedUint64(floatPK, query.Int64Value(math.MaxInt64)); ok {
		t.Fatalf("expected RowColFloat64 + MaxInt64 to reject inexact/saturating conversion")
	}
	if _, ok := encodePKOrderedUint64(floatPK, query.Uint64Value(math.MaxUint64)); ok {
		t.Fatalf("expected RowColFloat64 + MaxUint64 to reject inexact/saturating conversion")
	}
	if _, ok := encodePKOrderedUint64(floatPK, query.Int64Value(math.MinInt64)); !ok {
		t.Fatalf("expected RowColFloat64 + MinInt64 (-0x1p63, exact in float64) to succeed")
	}
	if _, ok := encodePKOrderedUint64(floatPK, query.Int64Value(42)); !ok {
		t.Fatalf("expected RowColFloat64 + Int64(42) to succeed")
	}
	if _, ok := encodePKOrderedUint64(floatPK, query.Uint64Value(42)); !ok {
		t.Fatalf("expected RowColFloat64 + Uint64(42) to succeed")
	}
	// Parity check: -0.0 and +0.0 must encode to identical ordered uint64.
	negZero, okNeg := encodePKOrderedUint64(floatPK, query.Float64Value(math.Copysign(0, -1)))
	posZero, okPos := encodePKOrderedUint64(floatPK, query.Float64Value(0))
	if !okNeg || !okPos || negZero != posZero {
		t.Fatalf("expected -0.0 and +0.0 to encode identically: neg=(%x,%v) pos=(%x,%v)", negZero, okNeg, posZero, okPos)
	}
}

func TestW5SqlJoin_DMLStatementNeedsDoc(t *testing.T) {
	baseMeta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			RowSchema: &collections.RowSchema{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
					{Name: "balance", Type: collections.RowColInt64},
					{Name: "payload", Type: collections.RowColJSON},
				},
			},
		},
	}

	mustParseUpdate := func(q string) *UpdateStmt {
		t.Helper()
		st, err := ParseUncached(q)
		if err != nil {
			t.Fatalf("ParseUncached(%q): %v", q, err)
		}
		return st.(*UpdateStmt)
	}

	stdStmt := mustParseUpdate(`UPDATE accounts SET balance = balance + v.d FROM (VALUES (1, 10)) AS v(id, d) WHERE accounts.id = v.id`)
	if dmlStatementNeedsDoc(baseMeta, stdStmt.Alias, stdStmt.Assignments, stdStmt.Where, stdStmt.Returning, false) {
		t.Fatalf("expected standard UPDATE FROM to NOT need _doc")
	}

	aliasStdStmt := mustParseUpdate(`UPDATE accounts AS a SET balance = balance + v.d FROM (VALUES (1, 10)) AS v(id, d) WHERE a.id = v.id`)
	if dmlStatementNeedsDoc(baseMeta, aliasStdStmt.Alias, aliasStdStmt.Assignments, aliasStdStmt.Where, aliasStdStmt.Returning, false) {
		t.Fatalf("expected aliased standard UPDATE FROM with declared cols to NOT need _doc")
	}

	retColsStmt := mustParseUpdate(`UPDATE accounts SET balance = balance + v.d FROM (VALUES (1, 10)) AS v(id, d) WHERE accounts.id = v.id RETURNING accounts.id, balance`)
	if dmlStatementNeedsDoc(baseMeta, retColsStmt.Alias, retColsStmt.Assignments, retColsStmt.Where, retColsStmt.Returning, false) {
		t.Fatalf("expected RETURNING explicit columns to NOT need _doc")
	}

	// Nil RowSchema must NOT panic and MUST return true.
	nilSchemaMeta := collections.CollectionMeta{Name: "raw_docs"}
	if !dmlStatementNeedsDoc(nilSchemaMeta, stdStmt.Alias, stdStmt.Assignments, stdStmt.Where, nil, false) {
		t.Fatalf("expected nil RowSchema to conservatively need _doc")
	}

	// Triggers must return true.
	if !dmlStatementNeedsDoc(baseMeta, stdStmt.Alias, stdStmt.Assignments, stdStmt.Where, nil, true) {
		t.Fatalf("expected hasTriggers=true to need _doc")
	}

	// Check constraints must return true.
	checkMeta := baseMeta
	checkSchema := *baseMeta.Options.RowSchema
	checkSchema.CheckConstraints = []collections.RowCheckConstraint{{Name: "pos", Expr: "balance >= 0"}}
	checkMeta.Options.RowSchema = &checkSchema
	if !dmlStatementNeedsDoc(checkMeta, stdStmt.Alias, stdStmt.Assignments, stdStmt.Where, nil, false) {
		t.Fatalf("expected CheckConstraints to need _doc")
	}

	// Generated columns must return true.
	genMeta := baseMeta
	genSchema := *baseMeta.Options.RowSchema
	genSchema.Columns = append(append([]collections.RowColumnDef(nil), genSchema.Columns...), collections.RowColumnDef{
		Name:          "doubled",
		Type:          collections.RowColInt64,
		GeneratedExpr: "balance * 2",
	})
	genMeta.Options.RowSchema = &genSchema
	if !dmlStatementNeedsDoc(genMeta, stdStmt.Alias, stdStmt.Assignments, stdStmt.Where, nil, false) {
		t.Fatalf("expected generated columns to need _doc")
	}

	mustNeedDocQueries := []struct {
		name string
		sql  string
	}{
		{"doc_in_where", `UPDATE accounts SET balance = 1 WHERE _doc IS NOT NULL`},
		{"qualified_doc_in_set", `UPDATE accounts SET payload = accounts._doc WHERE id = 1`},
		{"quoted_dotted_doc_in_where", `UPDATE accounts SET balance = 1 WHERE "accounts._doc" IS NOT NULL`},
		{"three_part_path_in_where", `UPDATE accounts SET balance = 1 WHERE public.accounts.balance > 0`},
		{"undeclared_target_field_in_where", `UPDATE accounts SET balance = 1 WHERE accounts.undeclared_field = 1`},
		{"undeclared_aliased_target_field_in_where", `UPDATE accounts AS a SET balance = 0 FROM (VALUES (1)) AS v(id) WHERE a.id = v.id AND a.extra = 1`},
		{"json_path_on_target", `UPDATE accounts SET balance = 1 WHERE accounts->'balance' IS NOT NULL`},
		{"returning_star", `UPDATE accounts SET balance = balance + 1 WHERE id = 1 RETURNING *`},
		{"row_to_json", `UPDATE accounts SET balance = 1 WHERE row_to_json(accounts) IS NOT NULL`},
		{"to_json", `UPDATE accounts SET balance = 1 RETURNING to_json(accounts)`},
		{"to_jsonb", `UPDATE accounts SET balance = 1 RETURNING to_jsonb(accounts)`},
		{"pg_catalog_to_jsonb", `UPDATE accounts SET balance = 1 RETURNING pg_catalog.to_jsonb(accounts)`},
		{"jsonb_func", `UPDATE accounts SET balance = 1 WHERE jsonb_typeof(payload) = 'object'`},
		{"subquery_in_where", `UPDATE accounts SET balance = 1 WHERE id IN (SELECT id FROM accounts)`},
	}
	for _, tc := range mustNeedDocQueries {
		u := mustParseUpdate(tc.sql)
		if !dmlStatementNeedsDoc(baseMeta, u.Alias, u.Assignments, u.Where, u.Returning, false) {
			t.Fatalf("%s: expected dmlStatementNeedsDoc=true for %q", tc.name, tc.sql)
		}
	}

	// Qualified RETURNING tbl.* AST must also return true.
	qualStarRet := []SelectItem{{Star: true, Expr: &IdentExpr{Parts: []string{"accounts"}}}}
	if !dmlStatementNeedsDoc(baseMeta, stdStmt.Alias, stdStmt.Assignments, stdStmt.Where, qualStarRet, false) {
		t.Fatalf("expected RETURNING accounts.* to need _doc")
	}

	// Opaque/unknown Expr must return true.
	if !dmlStatementNeedsDoc(baseMeta, stdStmt.Alias, stdStmt.Assignments, &opaqueTestExpr{}, nil, false) {
		t.Fatalf("expected opaque Expr to conservatively need _doc")
	}
}

func TestW5SqlJoin_LoadCollectionRowsByIDsWithOptions(t *testing.T) {
	dc, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := dc.(*Connector)
	db := stdsql.OpenDB(conn)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
	}()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE opt_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO opt_acct (id, balance, label) VALUES (1, 100, 'a'), (2, 200, 'b')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	col, err := conn.mgr.OpenCollection("opt_acct")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pkCol := col.MetaView().Options.RowSchema.Columns[0]
	id1, _ := encodePKQueryValueForSeek(pkCol, query.Int64Value(1))
	id2, _ := encodePKQueryValueForSeek(pkCol, query.Int64Value(2))
	ids := [][]byte{id1, id2}

	withDoc, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "opt_acct", "opt_acct", ids, newMemBudget(query.QueryOptions{}), true)
	if err != nil {
		t.Fatalf("load includeDoc=true: %v", err)
	}
	noDoc, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "opt_acct", "opt_acct", ids, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("load includeDoc=false: %v", err)
	}

	if len(withDoc.columns) != len(noDoc.columns) || len(withDoc.rows) != len(noDoc.rows) {
		t.Fatalf("layout mismatch: withDoc cols=%v rows=%d vs noDoc cols=%v rows=%d", withDoc.columns, len(withDoc.rows), noDoc.columns, len(noDoc.rows))
	}
	for i := range withDoc.columns {
		if withDoc.columns[i] != noDoc.columns[i] {
			t.Fatalf("col %d mismatch: %q vs %q", i, withDoc.columns[i], noDoc.columns[i])
		}
	}
	docIdx := noDoc.colIndex["_doc"]
	idIdx := noDoc.colIndex["_id"]
	balIdx := noDoc.colIndex["balance"]
	lblIdx := noDoc.colIndex["label"]
	for r := range noDoc.rows {
		if withDoc.rows[r][docIdx].Kind != query.KindBytes || len(withDoc.rows[r][docIdx].Bytes) == 0 {
			t.Fatalf("row %d includeDoc=true _doc = %+v, want non-empty JSON bytes", r, withDoc.rows[r][docIdx])
		}
		if noDoc.rows[r][docIdx].Kind != query.KindNull {
			t.Fatalf("row %d includeDoc=false _doc = %+v, want KindNull", r, noDoc.rows[r][docIdx])
		}
		if !bytes.Equal(withDoc.rows[r][idIdx].Bytes, noDoc.rows[r][idIdx].Bytes) {
			t.Fatalf("row %d _id mismatch: %x vs %x", r, withDoc.rows[r][idIdx].Bytes, noDoc.rows[r][idIdx].Bytes)
		}
		if withDoc.rows[r][balIdx].I64 != noDoc.rows[r][balIdx].I64 || withDoc.rows[r][lblIdx].AsString() != noDoc.rows[r][lblIdx].AsString() {
			t.Fatalf("row %d data mismatch: withDoc=%v noDoc=%v", r, withDoc.rows[r], noDoc.rows[r])
		}
	}

	// Context plumbing withMultiDMLOmitDoc must also omit _doc via loadCollectionRowsByIDs.
	ctxNoDoc, err := loadCollectionRowsByIDs(withMultiDMLOmitDoc(ctx), col, nil, nil, "opt_acct", "opt_acct", ids, newMemBudget(query.QueryOptions{}))
	if err != nil {
		t.Fatalf("load withMultiDMLOmitDoc: %v", err)
	}
	if ctxNoDoc.rows[0][docIdx].Kind != query.KindNull {
		t.Fatalf("withMultiDMLOmitDoc _doc = %+v, want KindNull", ctxNoDoc.rows[0][docIdx])
	}

	// Staged TemplateV1 JSON overlay inside a transaction must still extract updated fields when includeDoc=false.
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	staged := map[string]map[string][]byte{
		"opt_acct": {
			string(id1): []byte(`{"id":1,"balance":999,"label":"staged"}`),
		},
	}
	txTbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, tx, staged, "opt_acct", "opt_acct", ids, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		t.Fatalf("load staged tx includeDoc=false: %v", err)
	}
	if txTbl.rows[0][balIdx].I64 != 999 || txTbl.rows[0][lblIdx].AsString() != "staged" {
		t.Fatalf("staged overlay ignored: got bal=%d label=%q, want 999/'staged'", txTbl.rows[0][balIdx].I64, txTbl.rows[0][lblIdx].AsString())
	}
	if txTbl.rows[0][docIdx].Kind != query.KindNull {
		t.Fatalf("staged tx includeDoc=false _doc = %+v, want KindNull", txTbl.rows[0][docIdx])
	}
}

func TestW5SqlJoin_MultiDMLJoinSemantics(t *testing.T) {
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE join_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO join_acct (id, balance) VALUES (1, 100), (2, 200), (3, 300), (4, 400)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. Duplicate keys with residual WHERE where the FIRST duplicate fails WHERE
	// and the SECOND duplicate passes WHERE (PostgreSQL first-matching-row semantics).
	if _, err := db.ExecContext(ctx, `
		UPDATE join_acct
		SET balance = balance + v.d
		FROM (VALUES (1, 5), (1, 50), (1, 500), (999, 100), (NULL, 100)) AS v(id, d)
		WHERE join_acct.id = v.id AND v.d >= 20`); err != nil {
		t.Fatalf("duplicate+residual WHERE update: %v", err)
	}
	var bal1 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM join_acct WHERE id = 1`).Scan(&bal1); err != nil {
		t.Fatalf("select id=1: %v", err)
	}
	if bal1 != 150 {
		t.Fatalf("id=1 balance = %d, want 150 (second row matching residual WHERE)", bal1)
	}

	// 1b. Autocommit PK-fast-path with quoted `"join_acct._doc" IS NOT NULL` must
	// still materialize _doc (dmlStatementNeedsDoc == true) and update matching rows.
	beforeHits := multiDMLPointFastPathHits.Load()
	resQuotedDoc, err := db.ExecContext(ctx, `
		UPDATE join_acct
		SET balance = balance + v.d
		FROM (VALUES (1, 10), (2, 20)) AS v(id, d)
		WHERE join_acct.id = v.id AND "join_acct._doc" IS NOT NULL`)
	if err != nil {
		t.Fatalf("quoted _doc UPDATE FROM: %v", err)
	}
	if multiDMLPointFastPathHits.Load() == beforeHits {
		t.Fatalf("expected PK fast path hit for quoted _doc UPDATE FROM")
	}
	if n, err := resQuotedDoc.RowsAffected(); err != nil || n != 2 {
		t.Fatalf("quoted _doc rows affected = %d (err=%v), want 2", n, err)
	}
	var bal1After, bal2After int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM join_acct WHERE id = 1`).Scan(&bal1After); err != nil {
		t.Fatalf("select id=1 after quoted _doc: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM join_acct WHERE id = 2`).Scan(&bal2After); err != nil {
		t.Fatalf("select id=2 after quoted _doc: %v", err)
	}
	if bal1After != 160 || bal2After != 220 {
		t.Fatalf("balances after quoted _doc update = (%d, %d), want (160, 220)", bal1After, bal2After)
	}

	// 1c. Joined PK-fast-path UPDATE with explicit target alias referencing an
	// undeclared field (`a.extra = 1`) must retain _doc so memTable.resolvePath
	// can resolve `a.extra` from `a._doc`.
	if _, err := db.ExecContext(ctx, `CREATE TABLE alias_extra (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE alias_extra: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO alias_extra (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("INSERT alias_extra: %v", err)
	}
	aliasCol, err := conn.mgr.OpenCollection("alias_extra")
	if err != nil {
		t.Fatalf("OpenCollection alias_extra: %v", err)
	}
	aliasSQL := `UPDATE alias_extra AS a SET balance = 0 FROM (VALUES (1), (2)) AS v(id) WHERE a.id = v.id AND a.extra = 1`
	aliasParsed, err := ParseUncached(aliasSQL)
	if err != nil {
		t.Fatalf("ParseUncached aliasSQL: %v", err)
	}
	aliasUpdate := aliasParsed.(*UpdateStmt)
	if !dmlStatementNeedsDoc(aliasCol.MetaView(), aliasUpdate.Alias, aliasUpdate.Assignments, aliasUpdate.Where, aliasUpdate.Returning, false) {
		t.Fatalf("expected dmlStatementNeedsDoc=true for aliased undeclared field a.extra")
	}
	// Run evalMultiDMLJoin using execUpdateCore's exact omit-doc gate and a
	// pointLoader whose documents carry an extra undeclared JSON field in _doc.
	// If _doc were erroneously omitted, `a.extra = 1` would match 0 rows instead of 1.
	aliasJoinCtx := ctx
	if !dmlStatementNeedsDoc(aliasCol.MetaView(), aliasUpdate.Alias, aliasUpdate.Assignments, aliasUpdate.Where, aliasUpdate.Returning, false) {
		aliasJoinCtx = withMultiDMLOmitDoc(ctx)
	}
	stagedExtra := map[string]map[string][]byte{
		"alias_extra": {
			string(encodeInt64PKID(1)): []byte(`{"id":1,"balance":100,"extra":1}`),
			string(encodeInt64PKID(2)): []byte(`{"id":2,"balance":200,"extra":2}`),
		},
	}
	aliasPointLoader := func(loadCtx context.Context, col *collections.Collection, tblName, alias string, candIDs [][]byte, b *memBudget) (*memTable, error) {
		return loadCollectionRowsByIDs(loadCtx, col, nil, stagedExtra, tblName, alias, candIDs, b)
	}
	aliasRes, err := evalMultiDMLJoin(
		withMultiDMLPointLoader(aliasJoinCtx, aliasPointLoader),
		conn.mgr,
		aliasUpdate.Table, aliasUpdate.Alias, aliasUpdate.From, aliasUpdate.FromJoins, aliasUpdate.Where,
		nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil,
	)
	if err != nil {
		t.Fatalf("evalMultiDMLJoin aliased undeclared field: %v", err)
	}
	if !aliasRes.usedPKFastPath {
		t.Fatalf("expected PK fast path for aliased undeclared field UPDATE FROM")
	}
	if len(aliasRes.matchedIDs) != 1 || !bytes.Equal(aliasRes.matchedIDs[0], encodeInt64PKID(1)) {
		t.Fatalf("aliased undeclared field matched %d rows (ids=%x), want 1 row (id=1)", len(aliasRes.matchedIDs), aliasRes.matchedIDs)
	}
	if docIdx, ok := aliasRes.joinedTbl.colIndex["a._doc"]; !ok || aliasRes.joinedTbl.rows[0][docIdx].Kind != query.KindBytes {
		t.Fatalf("expected non-null a._doc on joined row, got ok=%v val=%+v", ok, aliasRes.joinedTbl.rows[0][docIdx])
	}
	// End-to-end autocommit SQL execution also hits PK fast path cleanly.
	beforeAliasHits := multiDMLPointFastPathHits.Load()
	if resAliasExtra, err := db.ExecContext(ctx, aliasSQL); err != nil {
		t.Fatalf("autocommit aliased undeclared field UPDATE FROM: %v", err)
	} else if n, err := resAliasExtra.RowsAffected(); err != nil || n != 0 {
		t.Fatalf("autocommit alias_extra rows affected = %d (err=%v), want 0", n, err)
	}
	if multiDMLPointFastPathHits.Load() == beforeAliasHits {
		t.Fatalf("expected PK fast path hit for autocommit aliased undeclared field UPDATE FROM")
	}

	// 2. Simulate rcLock origCandSet subset filtering (only IDs {2, 4} returned by pointLoader)
	// AND out-of-order pointLoader ([4, 2]) to prove uniqueToTargetRow handles both!
	stmt, err := ParseUncached(`UPDATE join_acct SET balance = balance + v.d FROM (VALUES (1, 10), (2, 20), (3, 30), (4, 40), (2, 999)) AS v(id, d) WHERE join_acct.id = v.id`)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	uStmt := stmt.(*UpdateStmt)

	for _, reverseOrder := range []bool{false, true} {
		name := "subset_in_order"
		if reverseOrder {
			name = "subset_reversed_order"
		}
		t.Run(name, func(t *testing.T) {
			allowed := map[string]struct{}{
				string(encodeInt64PKID(2)): {},
				string(encodeInt64PKID(4)): {},
			}
			pointLoader := func(loadCtx context.Context, col *collections.Collection, tblName, alias string, candIDs [][]byte, b *memBudget) (*memTable, error) {
				filtered := make([][]byte, 0, 2)
				for _, id := range candIDs {
					if _, ok := allowed[string(id)]; ok {
						filtered = append(filtered, id)
					}
				}
				if reverseOrder && len(filtered) == 2 {
					filtered[0], filtered[1] = filtered[1], filtered[0]
				}
				return loadCollectionRowsByIDsWithOptions(loadCtx, col, nil, nil, tblName, alias, filtered, b, false)
			}
			joinRes, err := evalMultiDMLJoin(
				withMultiDMLPointLoader(ctx, pointLoader),
				conn.mgr,
				uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where,
				nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil,
			)
			if err != nil {
				t.Fatalf("evalMultiDMLJoin: %v", err)
			}
			if !joinRes.usedPKFastPath {
				t.Fatalf("expected PK fast path")
			}
			if len(joinRes.matchedIDs) != 2 || len(joinRes.joinedTbl.rows) != 2 {
				t.Fatalf("matched=%d rows=%d, want 2", len(joinRes.matchedIDs), len(joinRes.joinedTbl.rows))
			}
			// Must match (2, 20) first (NOT (2, 999)) and (4, 40) second!
			idCol := joinRes.joinedTbl.colIndex["join_acct.id"]
			dCol := joinRes.joinedTbl.colIndex["v.d"]
			if gotID, gotD := joinRes.joinedTbl.rows[0][idCol].I64, joinRes.joinedTbl.rows[0][dCol].I64; gotID != 2 || gotD != 20 {
				t.Fatalf("row 0 = (id=%d, d=%d), want (2, 20)", gotID, gotD)
			}
			if gotID, gotD := joinRes.joinedTbl.rows[1][idCol].I64, joinRes.joinedTbl.rows[1][dCol].I64; gotID != 4 || gotD != 40 {
				t.Fatalf("row 1 = (id=%d, d=%d), want (4, 40)", gotID, gotD)
			}
		})
	}
}

func TestW5SqlJoin_FilterTemplateV1IncOpsWithProj(t *testing.T) {
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE inc_t (id BIGINT PRIMARY KEY, balance BIGINT, score BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	// Row 1: non-null balance & score. Row 2: NULL balance. Row 3: written before ALTER TABLE ADD COLUMN bonus.
	if _, err := db.ExecContext(ctx, `INSERT INTO inc_t (id, balance, score) VALUES (1, 100, 50), (2, NULL, 50), (3, 10, 20)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE inc_t ADD COLUMN bonus BIGINT`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
	}

	col, err := conn.mgr.OpenCollection("inc_t")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	schema := col.MetaView().Options.RowSchema
	balCol, _ := rowSchemaColumnByName(schema, "balance")
	bonusCol, _ := rowSchemaColumnByName(schema, "bonus")

	raw1, found, err := col.GetInto(encodeInt64PKID(1), nil)
	if err != nil || !found {
		t.Fatalf("Get row 1: found=%v err=%v", found, err)
	}
	raw2, found, err := col.GetInto(encodeInt64PKID(2), nil)
	if err != nil || !found {
		t.Fatalf("Get row 2: found=%v err=%v", found, err)
	}
	raw3, found, err := col.GetInto(encodeInt64PKID(3), nil)
	if err != nil || !found {
		t.Fatalf("Get row 3: found=%v err=%v", found, err)
	}

	// Shared projector with superset/reordered paths.
	projPaths := []string{"score", "bonus", "balance"}
	sharedProj, err := col.NewRowFieldProjector(projPaths, collections.RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = sharedProj.Close() }()

	// Incompatible projector missing "bonus" (must fall back seamlessly).
	partialProj, err := col.NewRowFieldProjector([]string{"score"}, collections.RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector partial: %v", err)
	}
	defer func() { _ = partialProj.Close() }()

	opsIncBalBonus := []compiledUpdateOp{
		{Path: "balance", Kind: updateOpInc, DeltaI64: 10, RowCol: &balCol},
		{Path: "bonus", Kind: updateOpInc, DeltaI64: 5, RowCol: &bonusCol},
	}

	checkParity := func(label string, raw []byte, ops []compiledUpdateOp, wantLen int) {
		t.Helper()
		want, errWant := filterTemplateV1IncOpsForRawDoc(col, raw, ops)
		gotShared, errShared := filterTemplateV1IncOpsForRawDocWithProj(col, raw, ops, sharedProj, projPaths)
		gotPartial, errPartial := filterTemplateV1IncOpsForRawDocWithProj(col, raw, ops, partialProj, []string{"score"})
		gotNil, errNil := filterTemplateV1IncOpsForRawDocWithProj(col, raw, ops, nil, nil)
		if (errWant != nil) != (errShared != nil) || (errWant != nil) != (errPartial != nil) || (errWant != nil) != (errNil != nil) {
			t.Fatalf("%s error mismatch: want=%v shared=%v partial=%v nil=%v", label, errWant, errShared, errPartial, errNil)
		}
		if errWant != nil {
			return
		}
		if len(want) != wantLen || len(gotShared) != wantLen || len(gotPartial) != wantLen || len(gotNil) != wantLen {
			t.Fatalf("%s len mismatch: want=%d shared=%d partial=%d nil=%d (expected %d)", label, len(want), len(gotShared), len(gotPartial), len(gotNil), wantLen)
		}
		for i := range want {
			if want[i].Path != gotShared[i].Path || want[i].Kind != gotShared[i].Kind || want[i].DeltaI64 != gotShared[i].DeltaI64 {
				t.Fatalf("%s op[%d] mismatch: want=%+v got=%+v", label, i, want[i], gotShared[i])
			}
		}
	}

	// Row 1: balance=100 (kept), bonus missing (skipped) -> 1 op.
	checkParity("row1_nonnull_and_missing", raw1, opsIncBalBonus, 1)
	// Row 2: balance=NULL (skipped), bonus missing (skipped) -> 0 ops (NULL + 10 = NULL).
	checkParity("row2_null_and_missing", raw2, opsIncBalBonus, 0)
	// Row 3: balance=10 (kept), bonus missing after ALTER TABLE ADD COLUMN (skipped) -> 1 op.
	checkParity("row3_alter_add_col_missing", raw3, opsIncBalBonus, 1)
	// Overflow check: 100 + MaxInt64 must error identically.
	overflowOps := []compiledUpdateOp{{Path: "balance", Kind: updateOpInc, DeltaI64: math.MaxInt64, RowCol: &balCol}}
	checkParity("row1_overflow", raw1, overflowOps, 0)
}

func TestW5SqlJoin_ValidatePerRowUpdateOpsEnumColumns(t *testing.T) {
	db, conn, cleanup := openStreamTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TYPE w5_status AS ENUM ('open', 'closed')`); err != nil {
		t.Fatalf("CREATE TYPE enum: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE DOMAIN w5_pos_int AS BIGINT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE enum_t (id BIGINT PRIMARY KEY, st w5_status, qty w5_pos_int) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE enum_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE plain_t (id BIGINT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE plain_t: %v", err)
	}

	// 1. Table without enum/domain columns succeeds cleanly.
	plainOps := [][]compiledUpdateOp{
		{{Path: "val", Kind: updateOpSet, Val: query.Int64Value(1)}},
		{{Path: "val", Kind: updateOpSet, Val: query.Int64Value(2)}},
	}
	if err := validatePerRowUpdateOpsEnumColumns(ctx, conn.mgr, "plain_t", plainOps); err != nil {
		t.Fatalf("plain_t validatePerRowUpdateOpsEnumColumns: %v", err)
	}

	// 2. Valid enum + domain values pass identically.
	validOps := [][]compiledUpdateOp{
		{
			{Path: "st", Kind: updateOpSet, Val: query.StringValue("open")},
			{Path: "qty", Kind: updateOpSet, Val: query.Int64Value(5)},
		},
		{
			{Path: "st", Kind: updateOpSet, Val: query.StringValue("closed")},
			{Path: "qty", Kind: updateOpSet, Val: query.Int64Value(10)},
		},
	}
	if err := validatePerRowUpdateOpsEnumColumns(ctx, conn.mgr, "enum_t", validOps); err != nil {
		t.Fatalf("valid enum_t ops failed: %v", err)
	}

	// 3. Invalid enum label fails identically to validateUpdateOpsEnumColumns.
	badEnumRow := []compiledUpdateOp{{Path: "st", Kind: updateOpSet, Val: query.StringValue("bogus")}}
	errSingle := validateUpdateOpsEnumColumns(ctx, conn.mgr, "enum_t", append([]compiledUpdateOp(nil), badEnumRow...))
	errBatch := validatePerRowUpdateOpsEnumColumns(ctx, conn.mgr, "enum_t", [][]compiledUpdateOp{
		{{Path: "st", Kind: updateOpSet, Val: query.StringValue("open")}},
		append([]compiledUpdateOp(nil), badEnumRow...),
	})
	if errSingle == nil || errBatch == nil {
		t.Fatalf("expected error for invalid enum: single=%v batch=%v", errSingle, errBatch)
	}
	if errSingle.Error() != errBatch.Error() {
		t.Fatalf("enum error mismatch: single=%q batch=%q", errSingle.Error(), errBatch.Error())
	}

	// 4. Invalid domain value fails identically.
	badDomRow := []compiledUpdateOp{{Path: "qty", Kind: updateOpSet, Val: query.Int64Value(-3)}}
	errDomSingle := validateUpdateOpsEnumColumns(ctx, conn.mgr, "enum_t", append([]compiledUpdateOp(nil), badDomRow...))
	errDomBatch := validatePerRowUpdateOpsEnumColumns(ctx, conn.mgr, "enum_t", [][]compiledUpdateOp{
		{{Path: "qty", Kind: updateOpSet, Val: query.Int64Value(1)}},
		append([]compiledUpdateOp(nil), badDomRow...),
	})
	if errDomSingle == nil || errDomBatch == nil {
		t.Fatalf("expected error for invalid domain: single=%v batch=%v", errDomSingle, errDomBatch)
	}
	if errDomSingle.Error() != errDomBatch.Error() {
		t.Fatalf("domain error mismatch: single=%q batch=%q", errDomSingle.Error(), errDomBatch.Error())
	}

	// 5. Inc-only ops skip cleanly without error.
	incOnlyOps := [][]compiledUpdateOp{
		{{Path: "qty", Kind: updateOpInc, DeltaI64: 5}},
	}
	if err := validatePerRowUpdateOpsEnumColumns(ctx, conn.mgr, "enum_t", incOnlyOps); err != nil {
		t.Fatalf("inc-only ops failed: %v", err)
	}
}

func BenchmarkParseSelect1(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stmt, err := ParseUncached(`SELECT 1`)
		if err != nil {
			b.Fatalf("ParseUncached: %v", err)
		}
		if _, ok := stmt.(*SelectStmt); !ok {
			b.Fatalf("unexpected stmt: %T", stmt)
		}
	}
}

func BenchmarkParseValues_1024(b *testing.B) {
	q := buildValuesUpdateSQLForBench(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stmt, err := ParseUncached(q)
		if err != nil {
			b.Fatalf("ParseUncached: %v", err)
		}
		if u, ok := stmt.(*UpdateStmt); !ok || u.From == nil || u.From.Subquery == nil || len(u.From.Subquery.Values) != 1024 {
			b.Fatalf("unexpected parsed stmt: %T", stmt)
		}
	}
}
