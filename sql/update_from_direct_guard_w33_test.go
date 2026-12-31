package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestCompileSimpleIntGuardsDirectAndLazyFallbackW33(t *testing.T) {
	effSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
			{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
		},
	}
	meta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			Engine:    collections.EngineRow,
			RowSchema: effSchema,
		},
	}
	targetQuals := map[string]struct{}{"accounts": {}, "a": {}}
	targetColSet := map[string]struct{}{"_id": {}, "id": {}, "balance": {}}

	// Joined table layout: nTarget=2 (id, balance), FROM slots: 2=v.id, 3=v.delta, 4=v.amt, 5=v.min_bal
	joinedTbl := &memTable{
		colIndex: map[string]int{
			"id":        0,
			"balance":   1,
			"v.id":      2,
			"v.delta":   3,
			"v.amt":     4,
			"v.min_bal": 5,
		},
		rows: [][]query.Value{
			{query.Int64Value(1), query.Int64Value(100), query.Int64Value(1), query.Int64Value(-25), query.Int64Value(30), query.Int64Value(50)},
			{query.Int64Value(2), query.Int64Value(10), query.Int64Value(2), query.Int64Value(-20), query.Int64Value(5), query.Int64Value(0)},
		},
	}
	nTarget := 2

	cases := []struct {
		name   string
		expr   Expr
		params []ParamValue
		want   []sqlSimpleIntGuard
	}{
		{
			name: "col_gte_zero",
			expr: &BinaryExpr{
				Op:    query.OpGte,
				Left:  &IdentExpr{Parts: []string{"balance"}},
				Right: &LiteralExpr{Val: query.Int64Value(0)},
			},
			want: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: 0, rhs: 0},
				{op: query.OpGte, addend: 0, rhs: 0},
			},
		},
		{
			name: "col_plus_from_delta_gte_zero",
			expr: &BinaryExpr{
				Op: query.OpGte,
				Left: &BinaryExpr{
					Op:    query.OpAdd,
					Left:  &IdentExpr{Parts: []string{"a", "balance"}},
					Right: &IdentExpr{Parts: []string{"v", "delta"}},
				},
				Right: &LiteralExpr{Val: query.Int64Value(0)},
			},
			want: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: -25, rhs: 0},
				{op: query.OpGte, addend: -20, rhs: 0},
			},
		},
		{
			name: "from_delta_plus_col_gte_zero",
			expr: &BinaryExpr{
				Op: query.OpGte,
				Left: &BinaryExpr{
					Op:    query.OpAdd,
					Left:  &IdentExpr{Parts: []string{"v", "delta"}},
					Right: &IdentExpr{Parts: []string{"balance"}},
				},
				Right: &LiteralExpr{Val: query.Int64Value(0)},
			},
			want: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: -25, rhs: 0},
				{op: query.OpGte, addend: -20, rhs: 0},
			},
		},
		{
			name: "col_minus_from_amt_gte_zero",
			expr: &BinaryExpr{
				Op: query.OpGte,
				Left: &BinaryExpr{
					Op:    query.OpSub,
					Left:  &IdentExpr{Parts: []string{"balance"}},
					Right: &IdentExpr{Parts: []string{"v", "amt"}},
				},
				Right: &LiteralExpr{Val: query.Int64Value(0)},
			},
			want: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: -30, rhs: 0},
				{op: query.OpGte, addend: -5, rhs: 0},
			},
		},
		{
			name: "col_plus_param_gte_from_min_bal",
			expr: &BinaryExpr{
				Op: query.OpGte,
				Left: &BinaryExpr{
					Op:    query.OpAdd,
					Left:  &IdentExpr{Parts: []string{"balance"}},
					Right: &ParamExpr{Index: 0},
				},
				Right: &IdentExpr{Parts: []string{"v", "min_bal"}},
			},
			params: []ParamValue{{Val: query.Int64Value(-10)}},
			want: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: -10, rhs: 50},
				{op: query.OpGte, addend: -10, rhs: 0},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			projCol, colName, guards, ok := compileSimpleIntGuardsDirect(tc.expr, targetQuals, targetColSet, joinedTbl, nTarget, meta, tc.params, 1<<20, 0)
			if !ok {
				t.Fatalf("expected directOK=true")
			}
			if projCol != "balance" || colName != "balance" {
				t.Fatalf("col=(%q,%q), want (balance,balance)", projCol, colName)
			}
			if len(guards) != len(tc.want) {
				t.Fatalf("len(guards)=%d, want %d", len(guards), len(tc.want))
			}
			for i := range tc.want {
				if guards[i] != tc.want[i] {
					t.Fatalf("guards[%d]=%+v, want %+v", i, guards[i], tc.want[i])
				}
			}
		})
	}

	// Reject OpSub with MinInt64 via param constant.
	subMinParam := &BinaryExpr{
		Op: query.OpGte,
		Left: &BinaryExpr{
			Op:    query.OpSub,
			Left:  &IdentExpr{Parts: []string{"balance"}},
			Right: &ParamExpr{Index: 0},
		},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	if _, _, _, ok := compileSimpleIntGuardsDirect(subMinParam, targetQuals, targetColSet, joinedTbl, nTarget, meta, []ParamValue{{Val: query.Int64Value(math.MinInt64)}}, 1<<20, 0); ok {
		t.Fatalf("expected OpSub MinInt64 param to return false")
	}

	// Reject OpSub with MinInt64 from FROM row slot.
	subMinRowTbl := &memTable{
		colIndex: map[string]int{"id": 0, "balance": 1, "v.amt": 2},
		rows: [][]query.Value{
			{query.Int64Value(1), query.Int64Value(10), query.Int64Value(math.MinInt64)},
		},
	}
	subMinFrom := &BinaryExpr{
		Op: query.OpGte,
		Left: &BinaryExpr{
			Op:    query.OpSub,
			Left:  &IdentExpr{Parts: []string{"balance"}},
			Right: &IdentExpr{Parts: []string{"v", "amt"}},
		},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	if _, _, _, ok := compileSimpleIntGuardsDirect(subMinFrom, targetQuals, targetColSet, subMinRowTbl, 2, meta, nil, 1<<20, 0); ok {
		t.Fatalf("expected OpSub MinInt64 FROM cell to return false")
	}

	// Reject non-KindInt64 FROM cells (NULL, float, string).
	badVals := []query.Value{
		query.NullValue(),
		query.Float64Value(1.5),
		query.BytesValue([]byte("5")),
	}
	for _, bv := range badVals {
		badTbl := &memTable{
			colIndex: map[string]int{"id": 0, "balance": 1, "v.delta": 2},
			rows: [][]query.Value{
				{query.Int64Value(1), query.Int64Value(10), bv},
			},
		}
		expr := &BinaryExpr{
			Op: query.OpGte,
			Left: &BinaryExpr{
				Op:    query.OpAdd,
				Left:  &IdentExpr{Parts: []string{"balance"}},
				Right: &IdentExpr{Parts: []string{"v", "delta"}},
			},
			Right: &LiteralExpr{Val: query.Int64Value(0)},
		}
		if _, _, _, ok := compileSimpleIntGuardsDirect(expr, targetQuals, targetColSet, badTbl, 2, meta, nil, 1<<20, 0); ok {
			t.Fatalf("expected non-KindInt64 FROM cell (%v) to return false", bv.Kind)
		}
	}

	// Memory budget check: exact boundary, exhausted, and joinUsedBytes >= limit.
	simpleExpr := &BinaryExpr{
		Op:    query.OpGte,
		Left:  &IdentExpr{Parts: []string{"balance"}},
		Right: &LiteralExpr{Val: query.Int64Value(0)},
	}
	// 2 rows * 24 bytes = 48 bytes.
	if _, _, _, ok := compileSimpleIntGuardsDirect(simpleExpr, targetQuals, targetColSet, joinedTbl, nTarget, meta, nil, 47, 0); ok {
		t.Fatalf("expected maxMem=47 for 2 rows (48B) to return false")
	}
	if _, _, _, ok := compileSimpleIntGuardsDirect(simpleExpr, targetQuals, targetColSet, joinedTbl, nTarget, meta, nil, 48, 0); !ok {
		t.Fatalf("expected maxMem=48 for 2 rows (48B) to return true")
	}
	if _, _, _, ok := compileSimpleIntGuardsDirect(simpleExpr, targetQuals, targetColSet, joinedTbl, nTarget, meta, nil, 100, 100); ok {
		t.Fatalf("expected joinUsedBytes==limit to return false")
	}
	if _, _, _, ok := compileSimpleIntGuardsDirect(simpleExpr, targetQuals, targetColSet, joinedTbl, nTarget, meta, nil, 100, 53); ok {
		t.Fatalf("expected remaining 47B for 2 rows (48B) to return false")
	}
	if _, _, _, ok := compileSimpleIntGuardsDirect(simpleExpr, targetQuals, targetColSet, joinedTbl, nTarget, meta, nil, 48, -10); !ok {
		t.Fatalf("expected negative joinUsedBytes clamped to 0 to succeed at maxMem=48")
	}

	// Lazy AST fallback in guardForRow with explicit alias and dotted/escaped column name.
	spec := &sqlRCGuardSpec{
		tableName:        "accounts",
		alias:            "a",
		simpleIntColName: `a.b\c`,
		simpleIntGuards: []sqlSimpleIntGuard{
			{op: query.OpGte, addend: -25, rhs: 10},
			{op: query.OpGt, addend: 0, rhs: 5},
		},
	}
	e0 := spec.guardForRow(0)
	b0, ok := e0.(*BinaryExpr)
	if !ok || b0.Op != query.OpGte {
		t.Fatalf("guardForRow(0) unexpected root: %#v", e0)
	}
	lhsAdd, ok := b0.Left.(*BinaryExpr)
	if !ok || lhsAdd.Op != query.OpAdd {
		t.Fatalf("guardForRow(0) expected OpAdd lhs, got %#v", b0.Left)
	}
	id0, ok := lhsAdd.Left.(*IdentExpr)
	if !ok || len(id0.Parts) != 2 || id0.Parts[0] != "a" || id0.Parts[1] != `a.b\c` {
		t.Fatalf("guardForRow(0) ident=%#v, want [a, a.b\\c]", lhsAdd.Left)
	}
	e1 := spec.guardForRow(1)
	b1, ok := e1.(*BinaryExpr)
	if !ok || b1.Op != query.OpGt {
		t.Fatalf("guardForRow(1) unexpected root: %#v", e1)
	}
	id1, ok := b1.Left.(*IdentExpr)
	if !ok || len(id1.Parts) != 2 || id1.Parts[0] != "a" || id1.Parts[1] != `a.b\c` {
		t.Fatalf("guardForRow(1) ident=%#v, want [a, a.b\\c]", b1.Left)
	}

	// End-to-end lazy AST fallback via newEvaluator on NULL and int64 overflow target rows,
	// aliased UPDATE, and dotted/escaped column names.
	t.Run("lazy_evaluator_null_and_overflow_and_alias", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		db, conn, cleanup := openDocRebaseTestDB(t)
		defer cleanup()

		if _, _, _, ok := compileSimpleIntGuardsDirect(
			&BinaryExpr{
				Op:    query.OpGte,
				Left:  &IdentExpr{Parts: []string{"a", `a.b\c`}},
				Right: &LiteralExpr{Val: query.Int64Value(0)},
			},
			map[string]struct{}{"accounts": {}, "a": {}},
			map[string]struct{}{"_id": {}, "id": {}, `a.b\c`: {}},
			&memTable{
				colIndex: map[string]int{"id": 0, `a.b\c`: 1},
				rows:     [][]query.Value{{query.Int64Value(1), query.Int64Value(10)}},
			},
			2,
			collections.CollectionMeta{
				Options: collections.CollectionOptions{
					RowSchema: &collections.RowSchema{
						Columns: []collections.RowColumnDef{
							{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
							{Name: `a.b\c`, Type: collections.RowColInt64, DeclaredType: "BIGINT"},
						},
					},
				},
			},
			nil,
			1<<20,
			0,
		); !ok {
			t.Fatalf("expected compileSimpleIntGuardsDirect to accept dotted/escaped column name")
		}
		meta := collections.CollectionMeta{
			Name: "acct_esc",
			Options: collections.CollectionOptions{
				Engine: collections.EngineRow,
				RowSchema: &collections.RowSchema{
					Columns: []collections.RowColumnDef{
						{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true},
						{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: true},
					},
				},
			},
		}
		if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
			t.Fatalf("CreateCollectionWithStatus: %v", err)
		}
		col, err := conn.mgr.OpenCollection("acct_esc")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO acct_esc (id, balance) VALUES (1, NULL), (2, 100), (3, 9223372036854775807)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		gs := &sqlRCGuardSpec{
			ctx:              ctx,
			col:              col,
			meta:             col.Meta(),
			tableName:        "acct_esc",
			alias:            "a",
			simpleIntCol:     escapeRowFieldProjectorPath("balance"),
			simpleIntColName: "balance",
			simpleIntGuards: []sqlSimpleIntGuard{
				{op: query.OpGte, addend: 10, rhs: 0}, // row 1: NULL -> false
				{op: query.OpGte, addend: 10, rhs: 0}, // row 2: 100 + 10 >= 0 -> true
				{op: query.OpGte, addend: 10, rhs: 0}, // row 3: MaxInt64 + 10 -> overflow error
			},
		}

		// Verify NULL row evaluates to false cleanly.
		id1 := encodeInt64PKID(1)
		doc1, err := tx.Get("acct_esc", id1)
		if err != nil {
			t.Fatalf("Get(1): %v", err)
		}
		ev0, err := gs.newEvaluator(0, nil)
		if err != nil {
			t.Fatalf("newEvaluator(0): %v", err)
		}
		defer ev0.close()
		ok0, err := ev0.evalBool(id1, doc1)
		if err != nil || ok0 {
			t.Fatalf("row 1 NULL: ok=%v err=%v, want (false, nil)", ok0, err)
		}

		// Verify normal row evaluates to true cleanly.
		id2 := encodeInt64PKID(2)
		doc2, err := tx.Get("acct_esc", id2)
		if err != nil {
			t.Fatalf("Get(2): %v", err)
		}
		ev1, err := gs.newEvaluator(1, nil)
		if err != nil {
			t.Fatalf("newEvaluator(1): %v", err)
		}
		defer ev1.close()
		ok1, err := ev1.evalBool(id2, doc2)
		if err != nil || !ok1 {
			t.Fatalf("row 2 normal: ok=%v err=%v, want (true, nil)", ok1, err)
		}

		// Verify overflow row matches direct txWhereEvaluator(original AST) identically
		// (evalInt64 returns handled=false on MaxInt64 + 10 so guardForRow lazy AST fallback is required).
		if _, handled := gs.simpleIntGuards[2].evalInt64(math.MaxInt64); handled {
			t.Fatalf("expected simpleIntGuard.evalInt64(MaxInt64 + 10) to return handled=false")
		}
		id3 := encodeInt64PKID(3)
		doc3, err := tx.Get("acct_esc", id3)
		if err != nil {
			t.Fatalf("Get(3): %v", err)
		}
		ev2, err := gs.newEvaluator(2, nil)
		if err != nil {
			t.Fatalf("newEvaluator(2): %v", err)
		}
		defer ev2.close()
		gotOK, gotErr := ev2.evalBool(id3, doc3)
		origAST := &BinaryExpr{
			Op: query.OpGte,
			Left: &BinaryExpr{
				Op:    query.OpAdd,
				Left:  &IdentExpr{Parts: []string{"a", "balance"}},
				Right: &LiteralExpr{Val: query.Int64Value(10)},
			},
			Right: &LiteralExpr{Val: query.Int64Value(0)},
		}
		evOrig, err := newTxWhereEvaluator(ctx, col, col.Meta(), nil, "acct_esc", "a", origAST, nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("newTxWhereEvaluator(orig): %v", err)
		}
		defer evOrig.close()
		wantOK, wantErr := evOrig.evalBool(id3, doc3)
		if (gotErr == nil) != (wantErr == nil) || gotOK != wantOK {
			t.Fatalf("overflow parity mismatch: lazy=(%v,%v) orig=(%v,%v)", gotOK, gotErr, wantOK, wantErr)
		}

		// Also verify filterGuardedCandidatesWithDocs preserves nil perRowGuards and
		// slices simpleIntGuards cleanly on a partial pass.
		keptIDs, _, _, keptGuards, keptSimple, fErr := filterGuardedCandidatesWithDocs(
			ctx, tx, "acct_esc", nil,
			[][]byte{id1, id2}, nil, nil,
			&sqlRCGuardSpec{
				ctx:              gs.ctx,
				col:              gs.col,
				meta:             gs.meta,
				tableName:        gs.tableName,
				alias:            gs.alias,
				simpleIntCol:     gs.simpleIntCol,
				simpleIntColName: gs.simpleIntColName,
				simpleIntGuards:  gs.simpleIntGuards[:2],
			},
			nil, 0,
		)
		if fErr != nil {
			t.Fatalf("filterGuardedCandidatesWithDocs: %v", fErr)
		}
		if len(keptIDs) != 1 || keptGuards != nil || len(keptSimple) != 1 {
			t.Fatalf("partial pass got keptIDs=%d keptGuardsNil=%v keptSimple=%d, want 1/true/1", len(keptIDs), keptGuards == nil, len(keptSimple))
		}
	})
}

func TestValuesHasDuplicateJoinKeysInt64FastPathW33(t *testing.T) {
	pkCol := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
	targetCols := []string{"id", "balance"}
	pkJoinWhere := &BinaryExpr{
		Op:    query.OpEq,
		Left:  &IdentExpr{Parts: []string{"accounts", "id"}},
		Right: &IdentExpr{Parts: []string{"v", "id"}},
	}
	makeFrom := func(rows [][]Expr) *TableRef {
		return &TableRef{
			Alias:         "v",
			ColumnAliases: []string{"id"},
			Subquery:      &SelectStmt{Values: rows},
		}
	}

	// Unique int64s.
	hasDup, ok := valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{&LiteralExpr{Val: query.Int64Value(2)}},
		{&LiteralExpr{Val: query.Int64Value(3)}},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
	if !ok || hasDup {
		t.Fatalf("unique int64s: hasDup=%v ok=%v, want (false, true)", hasDup, ok)
	}

	// Duplicate int64s.
	hasDup, ok = valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{&LiteralExpr{Val: query.Int64Value(2)}},
		{&LiteralExpr{Val: query.Int64Value(1)}},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
	if !ok || !hasDup {
		t.Fatalf("duplicate int64s: hasDup=%v ok=%v, want (true, true)", hasDup, ok)
	}

	// NULL entries are skipped without error.
	hasDup, ok = valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.NullValue()}},
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{&LiteralExpr{Val: query.NullValue()}},
		{&LiteralExpr{Val: query.Int64Value(2)}},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
	if !ok || hasDup {
		t.Fatalf("NULL + unique int64s: hasDup=%v ok=%v, want (false, true)", hasDup, ok)
	}

	// Mixed int64 + string falls through to encoded map and rejects unencodable string.
	hasDup, ok = valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{&LiteralExpr{Val: query.BytesValue([]byte("1"))}},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
	if ok || hasDup {
		t.Fatalf("mixed int64 + string: hasDup=%v ok=%v, want (false, false)", hasDup, ok)
	}

	// Mixed int64 + uint64 falls through to encoded map and detects duplicate key 1.
	hasDup, ok = valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{&LiteralExpr{Val: query.Uint64Value(1)}},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
	if !ok || !hasDup {
		t.Fatalf("mixed int64 + uint64 duplicate: hasDup=%v ok=%v, want (true, true)", hasDup, ok)
	}

	// MaxMemoryBytes cap (3 rows * 64B = 192B).
	hasDup, ok = valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{&LiteralExpr{Val: query.Int64Value(2)}},
		{&LiteralExpr{Val: query.Int64Value(3)}},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 191)
	if ok || hasDup {
		t.Fatalf("maxMem cap exceeded: hasDup=%v ok=%v, want (false, false)", hasDup, ok)
	}

	// Nil cell returns (false, false).
	hasDup, ok = valuesHasDuplicateJoinKeys(makeFrom([][]Expr{
		{&LiteralExpr{Val: query.Int64Value(1)}},
		{nil},
	}), pkJoinWhere, "accounts", "", pkCol, targetCols, nil, 1<<20)
	if ok || hasDup {
		t.Fatalf("nil cell: hasDup=%v ok=%v, want (false, false)", hasDup, ok)
	}
}

func TestUpdateFromDirectGuardAndShapeChecksW33(t *testing.T) {
	t.Run("document_formats_guard_and_zero_match", func(t *testing.T) {
		formats := []struct {
			name   string
			format collections.DocumentFormat
		}{
			{name: "json", format: collections.DocumentFormatJSON},
			{name: "template-v1", format: collections.DocumentFormatTemplateV1},
		}
		for _, fc := range formats {
			t.Run(fc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				db, conn, cleanup := openDocRebaseTestDB(t)
				defer cleanup()

				_ = createDocAccountsCollectionForW32(t, conn, "accounts", fc.format)
				if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 10), (3, 50), (4, 5)`); err != nil {
					t.Fatalf("INSERT: %v", err)
				}

				// 0-match unguarded UPDATE ... FROM (VALUES ...) must not panic on empty deltaOps/perRow.
				res0, err := db.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (999, 5), (1000, 6)) AS v(id, delta) WHERE accounts.id = v.id`)
				if err != nil {
					t.Fatalf("0-match unguarded UPDATE: %v", err)
				}
				if aff, _ := res0.RowsAffected(); aff != 0 {
					t.Fatalf("0-match affected=%d, want 0", aff)
				}

				// Guarded partial-pass UPDATE with explicit alias.
				// id=1: 100-30=70 (pass), id=2: 10-20=-10 (reject), id=3: 50-50=0 (pass), id=4: 5-6=-1 (reject)
				res, err := db.ExecContext(ctx, `UPDATE accounts AS a SET balance = balance + v.delta FROM (VALUES (1, -30), (2, -20), (3, -50), (4, -6)) AS v(id, delta) WHERE a.id = v.id AND a.balance + v.delta >= 0`)
				if err != nil {
					t.Fatalf("guarded aliased UPDATE: %v", err)
				}
				if aff, _ := res.RowsAffected(); aff != 2 {
					t.Fatalf("guarded affected=%d, want 2", aff)
				}
				want := map[int64]int64{1: 70, 2: 10, 3: 0, 4: 5}
				for id, wantBal := range want {
					var got int64
					if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, id).Scan(&got); err != nil {
						t.Fatalf("SELECT id=%d: %v", id, err)
					}
					if got != wantBal {
						t.Fatalf("id=%d balance=%d, want %d", id, got, wantBal)
					}
				}
			})
		}
	})

	t.Run("row_concurrent_rc_rebase_conservation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		db, _, cleanup := openDocRebaseTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 10000), (2, 10000), (3, 10000), (4, 10000)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		// 0-match unguarded UPDATE on row engine too.
		if res0, err := db.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (999, 1)) AS v(id, delta) WHERE accounts.id = v.id`); err != nil {
			t.Fatalf("row 0-match UPDATE: %v", err)
		} else if aff, _ := res0.RowsAffected(); aff != 0 {
			t.Fatalf("row 0-match affected=%d, want 0", aff)
		}

		const workers = 4
		const iters = 25
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- err
						return
					}
					src := (worker+i)%4 + 1
					dst := (worker+i+1)%4 + 1
					q := fmt.Sprintf(`UPDATE accounts AS a SET balance = balance + v.delta FROM (VALUES (%d, -10), (%d, 10)) AS v(id, delta) WHERE a.id = v.id AND a.balance + v.delta >= 0`, src, dst)
					res, err := tx.ExecContext(ctx, q)
					if err != nil {
						_ = tx.Rollback()
						errCh <- err
						return
					}
					if aff, _ := res.RowsAffected(); aff != 2 {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("expected 2 affected rows, got %d", aff)
						return
					}
					if err := tx.Commit(); err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				t.Fatalf("worker error: %v", err)
			}
		}
		var total int64
		if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&total); err != nil {
			t.Fatalf("SUM(balance): %v", err)
		}
		if total != 40000 {
			t.Fatalf("conservation violated: total=%d, want 40000", total)
		}
	})

	t.Run("narrow_int4_overflow_shape_check", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		db, _, cleanup := openDocRebaseTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE narrow_accts (id BIGINT PRIMARY KEY, bal INTEGER NOT NULL) ENGINE = document`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO narrow_accts (id, bal) VALUES (1, 100), (2, 2147483640)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		_, err = tx.ExecContext(ctx, `UPDATE narrow_accts SET bal = bal + v.delta FROM (VALUES (1, 1), (2, 100)) AS v(id, delta) WHERE narrow_accts.id = v.id AND narrow_accts.bal + v.delta >= 0`)
		_ = tx.Rollback()
		var se *SQLStateError
		if err == nil || !errors.As(err, &se) || se.Code != "22003" {
			t.Fatalf("expected INT4 overflow (SQLSTATE 22003), got %v", err)
		}

		// Unit-level verification of heterogeneous perRow shape mismatch handling
		// (row 0 is BIGINT, row 1 is INTEGER) inside opsHaveNarrowSignedIntInc loop logic.
		bigCol := collections.RowColumnDef{Name: "big", Type: collections.RowColInt64, DeclaredType: "BIGINT"}
		narrowCol := collections.RowColumnDef{Name: "narrow", Type: collections.RowColInt64, DeclaredType: "INTEGER"}
		perRow := [][]compiledUpdateOp{
			{{Kind: updateOpInc, RowCol: &bigCol, Path: "big"}},
			{{Kind: updateOpInc, RowCol: &narrowCol, Path: "narrow"}},
		}
		firstOps := perRow[0]
		if opsHaveNarrowSignedIntInc(firstOps) {
			t.Fatalf("expected row 0 (BIGINT) to not be narrow")
		}
		foundNarrow := false
		for _, rOps := range perRow[1:] {
			sameShape := len(rOps) == len(firstOps)
			if sameShape {
				for j := range firstOps {
					if rOps[j].Kind != firstOps[j].Kind ||
						rOps[j].IsFloat != firstOps[j].IsFloat ||
						rOps[j].IsUint != firstOps[j].IsUint ||
						rOps[j].RowCol != firstOps[j].RowCol {
						sameShape = false
						break
					}
				}
			}
			if !sameShape && opsHaveNarrowSignedIntInc(rOps) {
				foundNarrow = true
				break
			}
		}
		if !foundNarrow {
			t.Fatalf("expected heterogeneous RowCol pointer difference to trigger opsHaveNarrowSignedIntInc")
		}
	})
}
