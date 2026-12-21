package sql_test

import (
	stdsql "database/sql"
	"errors"
	"slices"
	"testing"

	tdbsql "treedb.dev/sql"
)

func TestSQLUntypedAnyParamArray(t *testing.T) {
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, q := range []string{
		`CREATE TABLE notes (id BIGINT PRIMARY KEY, notebook_id BIGINT NOT NULL, title TEXT NOT NULL, done BOOLEAN NOT NULL, pinned BOOLEAN NOT NULL)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (1, 1, 'alpha', false, true)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (2, 2, 'beta', true, false)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (3, 3, 'gamma', false, false)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	queryIDs := func(q string, arg any) []int64 {
		t.Helper()
		rows, err := db.Query(q, arg)
		if err != nil {
			t.Fatalf("%s (%v): %v", q, arg, err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		return ids
	}

	const qInt = `SELECT id FROM notes WHERE notebook_id = ANY($1) ORDER BY id`
	if got := queryIDs(qInt, "{1}"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("BIGINT {1} = %v, want [1]", got)
	}
	if got := queryIDs(qInt, "{1,2}"); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("BIGINT {1,2} = %v, want [1 2]", got)
	}
	if got := queryIDs(qInt, "{}"); len(got) != 0 {
		t.Fatalf("BIGINT {} = %v, want []", got)
	}
	if got := queryIDs(qInt, nil); len(got) != 0 {
		t.Fatalf("BIGINT NULL = %v, want []", got)
	}

	const qText = `SELECT id FROM notes WHERE title = ANY($1) ORDER BY id`
	if got := queryIDs(qText, "{alpha,gamma}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("TEXT {alpha,gamma} = %v, want [1 3]", got)
	}
	if got := queryIDs(qText, "{}"); len(got) != 0 {
		t.Fatalf("TEXT {} = %v, want []", got)
	}

	const qAll = `SELECT id FROM notes WHERE notebook_id != ALL($1) ORDER BY id`
	if got := queryIDs(qAll, "{2}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("BIGINT != ALL {2} = %v, want [1 3]", got)
	}
	if got := queryIDs(qAll, "{}"); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("BIGINT != ALL {} = %v, want [1 2 3]", got)
	}

	// Arithmetic / unary / function LHS expressions (PR #836 review finding 1).
	const qExprAdd = `SELECT id FROM notes WHERE (notebook_id + 1) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprAdd, "{2,4}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("(notebook_id + 1) = ANY('{2,4}') = %v, want [1 3]", got)
	}
	const qExprUnary = `SELECT id FROM notes WHERE (-notebook_id) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprUnary, "{-2}"); !slices.Equal(got, []int64{2}) {
		t.Fatalf("(-notebook_id) = ANY('{-2}') = %v, want [2]", got)
	}
	const qExprFunc = `SELECT id FROM notes WHERE LOWER(title) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprFunc, "{beta}"); !slices.Equal(got, []int64{2}) {
		t.Fatalf("LOWER(title) = ANY('{beta}') = %v, want [2]", got)
	}

	// Nested multidimensional arrays (PR #836 review finding 2).
	var gotBool stdsql.NullBool
	if err := db.QueryRow(`SELECT 1 = ANY($1)`, "{{1,2},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ANY 1: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("1 = ANY('{{1,2},{3,4}}') = %+v, want true", gotBool)
	}
	if err := db.QueryRow(`SELECT 9 = ANY($1)`, "{{1,2},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ANY 9: %v", err)
	}
	if !gotBool.Valid || gotBool.Bool {
		t.Fatalf("9 = ANY('{{1,2},{3,4}}') = %+v, want false", gotBool)
	}
	if err := db.QueryRow(`SELECT 9 = ANY($1)`, "{{1,NULL},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ANY 9 with NULL: %v", err)
	}
	if gotBool.Valid {
		t.Fatalf("9 = ANY('{{1,NULL},{3,4}}') = %+v, want NULL", gotBool)
	}
	if err := db.QueryRow(`SELECT 1 = ANY($1)`, "{{1,NULL},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ANY 1 short-circuit with NULL: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("1 = ANY('{{1,NULL},{3,4}}') = %+v, want true", gotBool)
	}
	if err := db.QueryRow(`SELECT 5 > ALL($1)`, "{{1,2},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ALL 5 >: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("5 > ALL('{{1,2},{3,4}}') = %+v, want true", gotBool)
	}
	if err := db.QueryRow(`SELECT 3 > ALL($1)`, "{{1,2},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ALL 3 >: %v", err)
	}
	if !gotBool.Valid || gotBool.Bool {
		t.Fatalf("3 > ALL('{{1,2},{3,4}}') = %+v, want false", gotBool)
	}
	if err := db.QueryRow(`SELECT 5 > ALL($1)`, "{{1,NULL},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ALL 5 > with NULL: %v", err)
	}
	if gotBool.Valid {
		t.Fatalf("5 > ALL('{{1,NULL},{3,4}}') = %+v, want NULL", gotBool)
	}
	if err := db.QueryRow(`SELECT 2 > ALL($1)`, "{{1,NULL},{3,4}}").Scan(&gotBool); err != nil {
		t.Fatalf("nested ALL 2 > short-circuit with NULL: %v", err)
	}
	if !gotBool.Valid || gotBool.Bool {
		t.Fatalf("2 > ALL('{{1,NULL},{3,4}}') = %+v, want false", gotBool)
	}

	// CastExpr type modifiers stripped before appending [] (PR #836 review finding 3).
	if err := db.QueryRow(`SELECT CAST('a' AS VARCHAR(1)) = ANY($1)`, "{ab}").Scan(&gotBool); err != nil {
		t.Fatalf("VARCHAR(1) cast ANY: %v", err)
	}
	if !gotBool.Valid || gotBool.Bool {
		t.Fatalf("CAST('a' AS VARCHAR(1)) = ANY('{ab}') = %+v, want false", gotBool)
	}
	if err := db.QueryRow(`SELECT CAST('a' AS VARCHAR(1)) = ANY($1)`, "{a,ab}").Scan(&gotBool); err != nil {
		t.Fatalf("VARCHAR(1) cast ANY match: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("CAST('a' AS VARCHAR(1)) = ANY('{a,ab}') = %+v, want true", gotBool)
	}

	// LENGTH / COALESCE / NULLIF LHS expressions (PR #836 review finding 2).
	const qExprLen = `SELECT id FROM notes WHERE LENGTH(title) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprLen, "{4}"); !slices.Equal(got, []int64{2}) {
		t.Fatalf("LENGTH(title) = ANY('{4}') = %v, want [2]", got)
	}
	const qExprCoalesce = `SELECT id FROM notes WHERE COALESCE(id, 1) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprCoalesce, "{1,3}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("COALESCE(id, 1) = ANY('{1,3}') = %v, want [1 3]", got)
	}

	// Numeric cast aliases in arithmetic promotion (PR #836 review finding 3).
	const qExprFloatAdd = `SELECT id FROM notes WHERE (CAST(id AS FLOAT) + 1) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprFloatAdd, "{2.0,4.5}"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("(CAST(id AS FLOAT) + 1) = ANY('{2.0,4.5}') = %v, want [1]", got)
	}
	const qExprBigIntAdd = `SELECT id FROM notes WHERE (CAST(id AS BIGINT) + CAST(1 AS BIGINT)) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprBigIntAdd, "{2,4}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("(CAST(id AS BIGINT) + CAST(1 AS BIGINT)) = ANY('{2,4}') = %v, want [1 3]", got)
	}

	// ROUND and CASE LHS expressions (PR #836 round-3 review finding 1).
	const qExprRound = `SELECT id FROM notes WHERE ROUND(id) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprRound, "{1.0,3.0}"); !slices.Equal(got, []int64{1, 3}) {
		t.Fatalf("ROUND(id) = ANY('{1.0,3.0}') = %v, want [1 3]", got)
	}
	const qExprCase = `SELECT id FROM notes WHERE CASE WHEN id = 1 THEN 1 ELSE 2 END = ANY($1) ORDER BY id`
	if got := queryIDs(qExprCase, "{1}"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("CASE ... = ANY('{1}') = %v, want [1]", got)
	}

	// Subquery scalarTypes fallback (PR #836 round-4 codex P2).
	const qSubquery = `SELECT id FROM (SELECT id FROM notes) AS n WHERE id = ANY($1) ORDER BY id`
	if got := queryIDs(qSubquery, "{1}"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("subquery id = ANY('{1}') = %v, want [1]", got)
	}

	// Boolean predicate LHS: IN / BETWEEN / LIKE (PR #836 round-4 finding 4).
	const qExprInBool = `SELECT id FROM notes WHERE (id IN (1, 2)) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprInBool, "{true}"); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("(id IN (1, 2)) = ANY('{true}') = %v, want [1 2]", got)
	}

	// COUNT(*) = ANY($1) in HAVING (PR #836 round-5 finding 4).
	const qHavingCount = `SELECT notebook_id FROM notes GROUP BY notebook_id HAVING COUNT(*) = ANY($1) ORDER BY notebook_id`
	if got := queryIDs(qHavingCount, "{1}"); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("HAVING COUNT(*) = ANY('{1}') = %v, want [1 2 3]", got)
	}

	// AVG(id) = ANY($1) in HAVING (PR #836 round-6 finding 2).
	const qHavingAvg = `SELECT notebook_id FROM notes GROUP BY notebook_id HAVING AVG(id) = ANY($1) ORDER BY notebook_id`
	if got := queryIDs(qHavingAvg, "{1.0,2.5}"); !slices.Equal(got, []int64{1}) {
		t.Fatalf("HAVING AVG(id) = ANY('{1.0,2.5}') = %v, want [1]", got)
	}

	// GCD(id, 1) = ANY($1) (PR #836 round-7 finding 2).
	const qExprGCD = `SELECT id FROM notes WHERE GCD(id, 1) = ANY($1) ORDER BY id`
	if got := queryIDs(qExprGCD, "{1}"); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("GCD(id, 1) = ANY('{1}') = %v, want [1 2 3]", got)
	}

	// CAST(id AS INT) = ANY($1) accepts int64 values above int32 max (PR #836 round-7 finding 3).
	const qCastIntWide = `SELECT id FROM notes WHERE CAST(id AS INT) = ANY($1) ORDER BY id`
	if got := queryIDs(qCastIntWide, "{4294967296,2}"); !slices.Equal(got, []int64{2}) {
		t.Fatalf("CAST(id AS INT) = ANY('{4294967296,2}') = %v, want [2]", got)
	}

	// QUOTE_LITERAL and RANDOM (PR #836 round-8 finding 2).
	if err := db.QueryRow(`SELECT QUOTE_LITERAL('a') = ANY($1)`, `{"'a'"}`).Scan(&gotBool); err != nil {
		t.Fatalf("QUOTE_LITERAL ANY: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("QUOTE_LITERAL('a') = ANY(...) = %+v, want true", gotBool)
	}
	if err := db.QueryRow(`SELECT RANDOM() = ANY($1)`, "{2.5}").Scan(&gotBool); err != nil {
		t.Fatalf("RANDOM() ANY: %v", err)
	}
	if !gotBool.Valid || gotBool.Bool {
		t.Fatalf("RANDOM() = ANY('{2.5}') = %+v, want false", gotBool)
	}

	// CAST(1 AS INT2) = ANY('{40000,1}') rejects int2 overflow (PR #836 round-8 finding 3).
	if err := db.QueryRow(`SELECT CAST(1 AS INT2) = ANY($1)`, "{40000,1}").Scan(&gotBool); err == nil {
		t.Fatalf("expected INT2 overflow error for CAST(1 AS INT2) = ANY('{40000,1}')")
	}

	// MOD(1.5, 1) float promotion (PR #836 round-9 codex P2).
	if err := db.QueryRow(`SELECT MOD(1.5, 1) = ANY($1)`, "{0.5}").Scan(&gotBool); err != nil {
		t.Fatalf("MOD(1.5, 1) ANY: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("MOD(1.5, 1) = ANY('{0.5}') = %+v, want true", gotBool)
	}

	// WIDTH_BUCKET -> INT8[] (PR #836 round-9 finding 4).
	if err := db.QueryRow(`SELECT WIDTH_BUCKET(5, 0, 10, 5) = ANY($1)`, "{3}").Scan(&gotBool); err != nil {
		t.Fatalf("WIDTH_BUCKET ANY: %v", err)
	}
	if !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("WIDTH_BUCKET(5, 0, 10, 5) = ANY('{3}') = %+v, want true", gotBool)
	}

	// Direct database/sql reconciliation of repeated $1 (PR #836 round-9 finding 6).
	var b1, b2 bool
	if err := db.QueryRow(`SELECT 1 = ANY($1), 1.5 = ANY($1)`, "{1.5}").Scan(&b1, &b2); err != nil {
		t.Fatalf("reconciled SQL SELECT 1 = ANY($1), 1.5 = ANY($1): %v", err)
	}
	if b1 || !b2 {
		t.Fatalf("SELECT 1 = ANY($1), 1.5 = ANY($1) with {1.5} = (%v, %v), want (false, true)", b1, b2)
	}

	// Table-backed compiler reconciliation of repeated $1 (deferred from PR #836 / #839).
	if got := queryIDs(`SELECT id FROM notes WHERE id = ANY($1) OR 1.5 = ANY($1) ORDER BY id`, "{1.5}"); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("reconciled table-backed id = ANY($1) OR 1.5 = ANY($1) with {1.5} = %v, want [1 2 3]", got)
	}
	if got := queryIDs(`SELECT id FROM notes WHERE id = ANY($1) OR 1.5 = ANY($1) ORDER BY id`, "{2}"); !slices.Equal(got, []int64{2}) {
		t.Fatalf("reconciled table-backed id = ANY($1) OR 1.5 = ANY($1) with {2} = %v, want [2]", got)
	}
	if got := queryIDs(`SELECT id FROM notes WHERE id = ANY($1) OR '2' = ANY($1) ORDER BY id`, "{2}"); !slices.Equal(got, []int64{2}) {
		t.Fatalf("reconciled table-backed id = ANY($1) OR '2' = ANY($1) with {2} = %v, want [2]", got)
	}

	// Incompatible repeated $1 targets fail closed with SQLSTATE 42804.
	for _, q := range []string{
		`SELECT id FROM notes WHERE id = ANY($1) OR title = ANY($1)`,
		`SELECT id FROM notes WHERE id = ANY($1) OR (id IN (1, 2)) = ANY($1)`,
		`SELECT 1 = ANY($1), 'a'::text = ANY($1)`,
	} {
		rows, err := db.Query(q, "{1}")
		if err == nil {
			_ = rows.Close()
			t.Fatalf("%s: expected SQLSTATE 42804, got nil", q)
		}
		var sqlErr *tdbsql.SQLStateError
		if !errors.As(err, &sqlErr) || sqlErr.Code != "42804" {
			t.Fatalf("%s: expected SQLSTATE 42804, got %v", q, err)
		}
	}

	// Additional #839/#870 LHS expressions: COALESCE(1+0, 0), LPAD/RPAD, ASCII, DOUBLE PRECISION.
	if err := db.QueryRow(`SELECT COALESCE(1 + 0, 0) = ANY($1)`, "{1}").Scan(&gotBool); err != nil || !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("COALESCE(1 + 0, 0) = ANY('{1}') = (%+v, %v), want (true, nil)", gotBool, err)
	}
	if err := db.QueryRow(`SELECT LPAD('a', 3, '0') = ANY($1)`, "{00a}").Scan(&gotBool); err != nil || !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("LPAD ANY = (%+v, %v), want (true, nil)", gotBool, err)
	}
	if err := db.QueryRow(`SELECT RPAD('a', 3, '0') = ANY($1)`, "{a00}").Scan(&gotBool); err != nil || !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("RPAD ANY = (%+v, %v), want (true, nil)", gotBool, err)
	}
	if err := db.QueryRow(`SELECT ASCII('A') = ANY($1)`, "{65}").Scan(&gotBool); err != nil || !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("ASCII('A') ANY = (%+v, %v), want (true, nil)", gotBool, err)
	}
	if err := db.QueryRow(`SELECT CAST(1 AS DOUBLE PRECISION) = ANY($1)`, "{1.0}").Scan(&gotBool); err != nil || !gotBool.Valid || !gotBool.Bool {
		t.Fatalf("DOUBLE PRECISION cast ANY = (%+v, %v), want (true, nil)", gotBool, err)
	}
}
