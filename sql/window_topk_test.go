package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"reflect"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func openRNTopKTestDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func execRNMust(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
}

func execRowNumberQueryRows(t *testing.T, db *stdsql.DB, q string) [][]any {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query failed: %s\nerr: %v", q, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out
}

func TestRowNumberTopK_MatcherAndParity(t *testing.T) {
	db, cleanup := openRNTopKTestDB(t)
	defer cleanup()

	execRNMust(t, db, `CREATE TABLE rn_items (id INT, grp TEXT, score INT, label TEXT)`)
	execRNMust(t, db, `CREATE TABLE rn_empty (id INT, grp TEXT, score INT)`)

	seed := []string{
		`INSERT INTO rn_items VALUES (1, 'a', 10, 'x')`,
		`INSERT INTO rn_items VALUES (2, 'a', 30, 'y')`,
		`INSERT INTO rn_items VALUES (3, 'a', 30, 'z')`, // tie on score
		`INSERT INTO rn_items VALUES (4, 'a', NULL, 'n1')`,
		`INSERT INTO rn_items VALUES (5, 'a', 20, 'w')`,
		`INSERT INTO rn_items VALUES (6, 'b', 50, 'only')`, // partition smaller than K=3
		`INSERT INTO rn_items VALUES (7, 'c', 5, 'p')`,
		`INSERT INTO rn_items VALUES (8, 'c', 5, 'q')`,
		`INSERT INTO rn_items VALUES (9, 'c', 5, 'r')`,
		`INSERT INTO rn_items VALUES (10, 'c', 5, 's')`,
		`INSERT INTO rn_items VALUES (11, NULL, 100, 'ng1')`,
		`INSERT INTO rn_items VALUES (12, NULL, 200, 'ng2')`,
		`INSERT INTO rn_items VALUES (13, NULL, NULL, 'ng3')`,
	}
	for _, stmt := range seed {
		execRNMust(t, db, stmt)
	}

	cases := []struct {
		name      string
		query     string
		wantMatch bool
		wantRows  [][]any
	}{
		{
			name:      "k1_eq_desc_tiebreak",
			wantMatch: true,
			query: `SELECT grp, id, score FROM (
				SELECT grp, id, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC, id ASC) AS rn
				FROM rn_items
			) r WHERE rn = 1 ORDER BY grp, id`,
			wantRows: [][]any{
				{"a", int64(4), nil}, // SQL default: DESC => NULLS FIRST
				{"b", int64(6), int64(50)},
				{"c", int64(7), int64(5)},
				{nil, int64(13), nil},
			},
		},
		{
			name:      "k3_lte_desc_nulls_last",
			wantMatch: true,
			query: `SELECT grp, id, score, rn FROM (
				SELECT grp, id, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST, id ASC) AS rn
				FROM rn_items
			) r WHERE r.rn <= 3 ORDER BY grp, rn`,
			wantRows: [][]any{
				{"a", int64(2), int64(30), int64(1)},
				{"a", int64(3), int64(30), int64(2)},
				{"a", int64(5), int64(20), int64(3)},
				{"b", int64(6), int64(50), int64(1)},
				{"c", int64(7), int64(5), int64(1)},
				{"c", int64(8), int64(5), int64(2)},
				{"c", int64(9), int64(5), int64(3)},
				{nil, int64(12), int64(200), int64(1)},
				{nil, int64(11), int64(100), int64(2)},
				{nil, int64(13), nil, int64(3)},
			},
		},
		{
			name:      "lt_bound_asc_nulls_first",
			wantMatch: true,
			query: `SELECT grp, id, score, rn FROM (
				SELECT grp, id, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score ASC NULLS FIRST, id ASC) AS rn
				FROM rn_items
			) r WHERE rn < 3 ORDER BY grp, rn`,
			wantRows: [][]any{
				{"a", int64(4), nil, int64(1)},
				{"a", int64(1), int64(10), int64(2)},
				{"b", int64(6), int64(50), int64(1)},
				{"c", int64(7), int64(5), int64(1)},
				{"c", int64(8), int64(5), int64(2)},
				{nil, int64(13), nil, int64(1)},
				{nil, int64(11), int64(100), int64(2)},
			},
		},
		{
			name:      "between_and_zero_cap",
			wantMatch: true,
			query: `SELECT grp, id, rn FROM (
				SELECT grp, id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
				FROM rn_items
			) r WHERE rn BETWEEN 1 AND 2 ORDER BY grp, rn`,
			wantRows: [][]any{
				{"a", int64(1), int64(1)},
				{"a", int64(2), int64(2)},
				{"b", int64(6), int64(1)},
				{"c", int64(7), int64(1)},
				{"c", int64(8), int64(2)},
				{nil, int64(11), int64(1)},
				{nil, int64(12), int64(2)},
			},
		},
		{
			name:      "rn_lte_zero_bails_out_to_full_eval",
			wantMatch: false,
			query: `SELECT grp, id FROM (
				SELECT grp, id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
				FROM rn_items
			) r WHERE rn <= 0`,
			wantRows: nil,
		},
		{
			name:      "empty_table",
			wantMatch: true,
			query: `SELECT grp, id, rn FROM (
				SELECT grp, id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC) AS rn
				FROM rn_empty
			) r WHERE rn <= 2`,
			wantRows: nil,
		},
		{
			name:      "groupby_inner_q078_shape",
			wantMatch: true,
			query: `SELECT grp, score, c, rn FROM (
				SELECT grp, score, COUNT(*) AS c,
				       ROW_NUMBER() OVER (PARTITION BY grp ORDER BY COUNT(*) DESC, score ASC) AS rn
				FROM rn_items
				WHERE grp IS NOT NULL
				GROUP BY grp, score
			) r WHERE rn <= 2 ORDER BY grp, rn`,
			wantRows: [][]any{
				{"a", int64(30), int64(2), int64(1)},
				{"a", int64(10), int64(1), int64(2)},
				{"b", int64(50), int64(1), int64(1)},
				{"c", int64(5), int64(4), int64(1)},
			},
		},
		{
			name:      "trailing_cte_q034_shape",
			wantMatch: true,
			query: `WITH r AS (
				SELECT grp, id, score, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY score DESC NULLS LAST, id ASC) AS rn
				FROM rn_items
				WHERE grp IS NOT NULL
			)
			SELECT grp, id, rn FROM r WHERE rn <= 2 ORDER BY grp, rn`,
			wantRows: [][]any{
				{"a", int64(2), int64(1)},
				{"a", int64(3), int64(2)},
				{"b", int64(6), int64(1)},
				{"c", int64(7), int64(1)},
				{"c", int64(8), int64(2)},
			},
		},
		{
			name:      "or_filter_bails_out",
			wantMatch: false,
			query: `SELECT grp, id FROM (
				SELECT grp, id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
				FROM rn_items
			) r WHERE rn = 1 OR id = 10 ORDER BY id`,
			wantRows: [][]any{
				{"a", int64(1)},
				{"b", int64(6)},
				{"c", int64(7)},
				{"c", int64(10)},
				{nil, int64(11)},
			},
		},
		{
			name:      "second_window_bails_out",
			wantMatch: false,
			query: `SELECT grp, id, tot FROM (
				SELECT grp, id,
				       ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn,
				       COUNT(*) OVER (PARTITION BY grp) AS tot
				FROM rn_items
				WHERE grp = 'a'
			) r WHERE rn <= 2 ORDER BY id`,
			wantRows: [][]any{
				{"a", int64(1), int64(5)},
				{"a", int64(2), int64(5)},
			},
		},
		{
			name:      "cte_in_subquery_bails_out",
			wantMatch: false,
			query: `WITH ranked AS (
				SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn
				FROM rn_items
				WHERE grp = 'a'
			)
			SELECT id FROM ranked WHERE rn = 1 AND 2 IN (SELECT id FROM ranked)`,
			wantRows: [][]any{
				{int64(1)},
			},
		},
		{
			name:      "cte_union_all_in_exists_bails_out",
			wantMatch: false,
			query: `WITH ranked AS (
				SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn
				FROM rn_items
				WHERE grp = 'a'
			)
			SELECT id FROM ranked WHERE rn = 1
			  AND EXISTS (SELECT 1 FROM rn_items WHERE id = -1 UNION ALL SELECT 1 FROM ranked WHERE rn = 2)`,
			wantRows: [][]any{
				{int64(1)},
			},
		},
		{
			name:      "select_star_shadow_bails_out",
			wantMatch: false,
			query: `SELECT grp, id FROM (
				SELECT rn_items.*, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn
				FROM rn_items
				WHERE grp = 'b'
			) r WHERE rn <= 1`,
			wantRows: [][]any{
				{"b", int64(6)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := Parse(tc.query)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			stmt, ok := parsed.(*SelectStmt)
			if !ok {
				t.Fatalf("Parse returned %T, want *SelectStmt", parsed)
			}
			matched := false
			if stmt.From.Subquery != nil {
				_, matched = matchSingleRowNumberSubquery(stmt.From.Subquery, stmt.Where, stmt.From.Alias, "", stmt.From.ColumnAliases, nil)
			} else if len(stmt.With) > 0 {
				_, matched = matchSingleRowNumberCTE(stmt, len(stmt.With)-1, nil)
			}
			if matched != tc.wantMatch {
				t.Fatalf("matcher got %v, want %v", matched, tc.wantMatch)
			}

			got := execRowNumberQueryRows(t, db, tc.query)
			if !reflect.DeepEqual(got, tc.wantRows) {
				t.Fatalf("rows mismatch:\ngot:  %v\nwant: %v", got, tc.wantRows)
			}
		})
	}
}

func TestRowNumberTopK_Round2ShadowingAndErrorParity(t *testing.T) {
	db, cleanup := openRNTopKTestDB(t)
	defer cleanup()

	// 1. SELECT * / t.* shadowing existing column named rn.
	execRNMust(t, db, `CREATE TABLE rn_shadow (id INT, rn INT)`)
	execRNMust(t, db, `INSERT INTO rn_shadow VALUES (1, 1), (2, 1)`)
	starQ := `SELECT id FROM (SELECT rn_shadow.*, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM rn_shadow) s WHERE rn <= 1 ORDER BY id`
	if got := execRowNumberQueryRows(t, db, starQ); !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("SELECT t.* shadowing mismatch: got %v, want [[1] [2]]", got)
	}

	// 2. UNNEST alias shadowing rn (both derived-table and trailing-CTE callers).
	execRNMust(t, db, `CREATE TABLE rn_unnest (id INT, items JSONB)`)
	execRNMust(t, db, `INSERT INTO rn_unnest VALUES (1, '[1]'), (2, '[1]')`)
	unnestDerivedQ := `SELECT s.id FROM (SELECT id, items, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM rn_unnest) s CROSS JOIN UNNEST(s.items) AS rn WHERE rn = 1 ORDER BY s.id`
	if got := execRowNumberQueryRows(t, db, unnestDerivedQ); !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("UNNEST derived-table shadowing mismatch: got %v, want [[1] [2]]", got)
	}
	unnestCTEQ := `WITH s AS (SELECT id, items, ROW_NUMBER() OVER (ORDER BY id DESC) AS rn FROM rn_unnest) SELECT s.id FROM s CROSS JOIN UNNEST(s.items) AS rn WHERE rn = 1 ORDER BY s.id`
	if got := execRowNumberQueryRows(t, db, unnestCTEQ); !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("UNNEST CTE shadowing mismatch: got %v, want [[1] [2]]", got)
	}

	// 3. Error parity: fallible window key with rn <= 0, fallible inner projection,
	//    and fallible outer predicate before rn = 1 in AND order.
	execRNMust(t, db, `CREATE TABLE rn_err (id INT, denom INT)`)
	execRNMust(t, db, `INSERT INTO rn_err VALUES (1, 1), (2, 0)`)

	errQueries := []struct {
		name string
		q    string
	}{
		{
			name: "zero_bound_fallible_order_key",
			q:    `SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY mod(1, denom)) AS rn FROM rn_err) r WHERE rn <= 0`,
		},
		{
			name: "fallible_inner_projection",
			q:    `SELECT id, m FROM (SELECT id, mod(1, denom) AS m, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_err) r WHERE rn = 1`,
		},
		{
			name: "fallible_outer_left_and",
			q:    `SELECT id FROM (SELECT id, denom, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_err) r WHERE mod(1, denom) = 0 AND rn = 1`,
		},
		{
			name: "between_fallible_lower_bound",
			q:    `SELECT id FROM (SELECT id, denom, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_err) r WHERE rn BETWEEN mod(1, denom) AND 1`,
		},
		{
			name: "inner_order_by_invalid_ordinal",
			q:    `SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_err ORDER BY 99) r WHERE rn = 1`,
		},
	}
	for _, tc := range errQueries {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.q)
			if err == nil {
				_ = rows.Close()
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// 4. Generated col0 shadowing & partial table alias list (PRRT_kwDOWSOVKs7LN5Av / PRRT_kwDOWSOVKs7LN2O-).
	execRNMust(t, db, `CREATE TABLE rn_gen (id INT)`)
	execRNMust(t, db, `INSERT INTO rn_gen VALUES (1), (2)`)
	col0Q := `SELECT id FROM (SELECT 1, id, ROW_NUMBER() OVER (ORDER BY id DESC) AS col0 FROM rn_gen) s WHERE col0 <= 1 ORDER BY id`
	if got := execRowNumberQueryRows(t, db, col0Q); !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("generated col0 shadowing mismatch: got %v, want [[1] [2]]", got)
	}
	partialAliasQ := `SELECT s."RN" FROM (SELECT ROW_NUMBER() OVER (ORDER BY id DESC) AS pos, 1 AS rn FROM rn_gen) AS s("RN") WHERE s.rn <= 1 ORDER BY s."RN"`
	if got := execRowNumberQueryRows(t, db, partialAliasQ); !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("partial alias shadowing mismatch: got %v, want [[1] [2]]", got)
	}

	// 5. Preserve original input row order for outer ORDER BY tie-breaking under LIMIT 1 (PRRT_kwDOWSOVKs7LN5A6).
	execRNMust(t, db, `CREATE TABLE rn_tie (grp TEXT, tie_key INT, id INT)`)
	execRNMust(t, db, `INSERT INTO rn_tie VALUES ('b', 1, 10), ('a', 1, 20)`)
	tieQ := `SELECT grp, id FROM (SELECT grp, tie_key, id, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn FROM rn_tie) r WHERE rn <= 1 ORDER BY tie_key LIMIT 1`
	if got := execRowNumberQueryRows(t, db, tieQ); !reflect.DeepEqual(got, [][]any{{"b", int64(10)}}) {
		t.Fatalf("tie-order LIMIT 1 mismatch: got %v, want [[b 10]]", got)
	}

	// 6. Volatile window keys (nextval/currval) must fall back to evalWindows (PRRT_kwDOWSOVKs7LONBA).
	// Note: TreeDB auto-creates sequences on first nextval() starting at 1.
	execRNMust(t, db, `CREATE TABLE rn_vol (id INT)`)
	execRNMust(t, db, `INSERT INTO rn_vol VALUES (10), (20), (30)`)
	volQ := `SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY (nextval('rn_seq') > 0) ORDER BY currval('rn_seq') DESC) AS rn FROM rn_vol) r WHERE rn = 1`
	parsedVol, err := Parse(volQ)
	if err != nil {
		t.Fatalf("Parse volatile query: %v", err)
	}
	volStmt := parsedVol.(*SelectStmt)
	if _, matched := matchSingleRowNumberSubquery(volStmt.From.Subquery, volStmt.Where, volStmt.From.Alias, "", volStmt.From.ColumnAliases, nil); matched {
		t.Fatalf("expected volatile window keys to fall back to evalWindows")
	}
	// On full evalWindows, all PARTITION BY keys run before ORDER BY keys, so
	// currval('rn_seq') is constant (3) for every row and the first input row (10) wins.
	if got := execRowNumberQueryRows(t, db, volQ); !reflect.DeepEqual(got, [][]any{{int64(10)}}) {
		t.Fatalf("volatile window key winner mismatch: got %v, want [[10]]", got)
	}

	// 7. OpConcat (||) lowering to JSONB concat can fail on invalid JSON in pruned rows (PRRT_kwDOWSOVKs7LONBC).
	execRNMust(t, db, `CREATE TABLE rn_jconcat (id INT, j JSONB, s TEXT)`)
	execRNMust(t, db, `INSERT INTO rn_jconcat VALUES (1, '{"a":1}', '{"b":2}'), (2, '{"a":2}', '{invalid')`)
	concatQ := `SELECT id, c FROM (SELECT id, j || s AS c, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_jconcat) r WHERE rn = 1`
	rows, err := db.Query(concatQ)
	if err == nil {
		_ = rows.Close()
		t.Fatalf("expected JSONB concat error on pruned row with invalid JSON, got nil")
	}

	// 8. Exact resolveIdentParts binding (PRRT_kwDOWSOVKs7LOhiL):
	//    (a) Derived table exposing "_doc" with {"RN": 1} + rn must NOT match Top-K.
	execRNMust(t, db, `CREATE TABLE rn_doc_fb (id INT)`)
	execRNMust(t, db, `INSERT INTO rn_doc_fb VALUES (1), (2)`)
	docFBQ := `SELECT d.id FROM (SELECT '{"RN":1}' AS "_doc", id, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_doc_fb) d WHERE d."RN" <= 1 ORDER BY d.id`
	parsedDocFB, err := Parse(docFBQ)
	if err != nil {
		t.Fatalf("Parse doc fallback query: %v", err)
	}
	docFBStmt := parsedDocFB.(*SelectStmt)
	if _, matched := matchSingleRowNumberSubquery(docFBStmt.From.Subquery, docFBStmt.Where, docFBStmt.From.Alias, "", docFBStmt.From.ColumnAliases, nil); matched {
		t.Fatalf("expected derived _doc fallback query to bail out of Top-K")
	}
	if got := execRowNumberQueryRows(t, db, docFBQ); !reflect.DeepEqual(got, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("derived _doc fallback mismatch: got %v, want [[1] [2]]", got)
	}

	//    (b) Quoted uppercase d."RN" against lowercase AS rn without _doc must
	//        NOT match Top-K and must evaluate to NULL <= 1 (0 rows, matching
	//        lowerExprForMem on full evalWindows rather than the buggy 1 row).
	upperQ := `SELECT d.id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn FROM rn_doc_fb) d WHERE d."RN" <= 1`
	parsedUpper, err := Parse(upperQ)
	if err != nil {
		t.Fatalf("Parse uppercase ident query: %v", err)
	}
	upperStmt := parsedUpper.(*SelectStmt)
	if _, matched := matchSingleRowNumberSubquery(upperStmt.From.Subquery, upperStmt.Where, upperStmt.From.Alias, "", upperStmt.From.ColumnAliases, nil); matched {
		t.Fatalf("expected quoted uppercase d.\"RN\" against AS rn to bail out of Top-K")
	}
	if got := execRowNumberQueryRows(t, db, upperQ); len(got) != 0 {
		t.Fatalf("quoted uppercase d.\"RN\" mismatch: got %v, want empty", got)
	}

	//    (c) CTE qualified with CTE name, alias, and CTE name while aliased.
	execRNMust(t, db, `CREATE TABLE rn_cte_qual (id INT, grp TEXT)`)
	execRNMust(t, db, `INSERT INTO rn_cte_qual VALUES (1, 'a'), (2, 'a'), (3, 'a'), (4, 'b'), (5, 'b')`)
	cteQualCases := []struct {
		name      string
		q         string
		wantMatch bool
		wantRows  [][]any
	}{
		{
			name:      "cte_name_qualified",
			q:         `WITH ranked AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn FROM rn_cte_qual) SELECT id FROM ranked WHERE ranked.rn <= 2 ORDER BY id`,
			wantMatch: true,
			wantRows:  [][]any{{int64(1)}, {int64(2)}, {int64(4)}, {int64(5)}},
		},
		{
			name:      "cte_alias_qualified",
			q:         `WITH ranked AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn FROM rn_cte_qual) SELECT id FROM ranked r WHERE r.rn <= 2 ORDER BY id`,
			wantMatch: true,
			wantRows:  [][]any{{int64(1)}, {int64(2)}, {int64(4)}, {int64(5)}},
		},
		{
			name:      "cte_name_qualified_when_aliased",
			q:         `WITH ranked AS (SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn FROM rn_cte_qual) SELECT id FROM ranked r WHERE ranked.rn <= 2 ORDER BY id`,
			wantMatch: true,
			wantRows:  [][]any{{int64(1)}, {int64(2)}, {int64(4)}, {int64(5)}},
		},
	}
	for _, tc := range cteQualCases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Parse(tc.q)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			s := p.(*SelectStmt)
			_, matched := matchSingleRowNumberCTE(s, len(s.With)-1, nil)
			if matched != tc.wantMatch {
				t.Fatalf("matchSingleRowNumberCTE got %v, want %v", matched, tc.wantMatch)
			}
			if got := execRowNumberQueryRows(t, db, tc.q); !reflect.DeepEqual(got, tc.wantRows) {
				t.Fatalf("rows mismatch: got %v, want %v", got, tc.wantRows)
			}
		})
	}

	//    (d) Unordered ROW_NUMBER() fast path preserves exact scan order and ranks (PRRT_kwDOWSOVKs7LOhiT).
	unorderedPartQ := `SELECT grp, id, rn FROM (SELECT grp, id, ROW_NUMBER() OVER (PARTITION BY grp) AS rn FROM rn_cte_qual) r WHERE rn <= 2 ORDER BY id`
	parsedUnord, err := Parse(unorderedPartQ)
	if err != nil {
		t.Fatalf("Parse unordered query: %v", err)
	}
	unordStmt := parsedUnord.(*SelectStmt)
	if _, matched := matchSingleRowNumberSubquery(unordStmt.From.Subquery, unordStmt.Where, unordStmt.From.Alias, "", unordStmt.From.ColumnAliases, nil); !matched {
		t.Fatalf("expected unordered ROW_NUMBER() query to match Top-K")
	}
	wantUnord := [][]any{{"a", int64(1), int64(1)}, {"a", int64(2), int64(2)}, {"b", int64(4), int64(1)}, {"b", int64(5), int64(2)}}
	if got := execRowNumberQueryRows(t, db, unorderedPartQ); !reflect.DeepEqual(got, wantUnord) {
		t.Fatalf("unordered partitioned ROW_NUMBER() mismatch: got %v, want %v", got, wantUnord)
	}
	unorderedGlobalQ := `SELECT id, rn FROM (SELECT id, ROW_NUMBER() OVER () AS rn FROM rn_cte_qual) r WHERE rn <= 2`
	wantGlobal := [][]any{{int64(1), int64(1)}, {int64(2), int64(2)}}
	if got := execRowNumberQueryRows(t, db, unorderedGlobalQ); !reflect.DeepEqual(got, wantGlobal) {
		t.Fatalf("unordered global ROW_NUMBER() mismatch: got %v, want %v", got, wantGlobal)
	}
}

func TestRowNumberTopK_LateralJoinBarrier(t *testing.T) {
	db, cleanup := openRNTopKTestDB(t)
	defer cleanup()

	execRNMust(t, db, `CREATE TABLE rn_lat (id INT, grp TEXT)`)
	execRNMust(t, db, `INSERT INTO rn_lat VALUES (1, 'a'), (2, 'a')`)

	cases := []struct {
		name string
		q    string
	}{
		{
			name: "cross_join_lateral_where_bound",
			q: `WITH ranked AS (
				SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
				FROM rn_lat
			)
			SELECT r.id
			FROM ranked r
			CROSS JOIN LATERAL (SELECT mod(1, CASE WHEN r.id = 2 THEN 0 ELSE 1 END) AS v) l
			WHERE r.rn <= 1`,
		},
		{
			name: "inner_join_lateral_on_bound",
			q: `WITH ranked AS (
				SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
				FROM rn_lat
			)
			SELECT r.id
			FROM ranked r
			INNER JOIN LATERAL (SELECT mod(1, CASE WHEN r.id = 2 THEN 0 ELSE 1 END) AS v) l ON r.rn <= 1`,
		},
		{
			name: "joined_cte_then_inner_join_lateral_on_bound",
			q: `WITH ranked AS (
				SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
				FROM rn_lat
			)
			SELECT r.id
			FROM rn_lat base
			INNER JOIN ranked r ON base.id = r.id
			INNER JOIN LATERAL (SELECT mod(1, CASE WHEN r.id = 2 THEN 0 ELSE 1 END) AS v) l ON r.rn <= 1`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Parse(tc.q)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			s := p.(*SelectStmt)
			if _, matched := matchSingleRowNumberCTE(s, len(s.With)-1, nil); matched {
				t.Fatalf("matchSingleRowNumberCTE unexpectedly matched correlated LATERAL query %s", tc.name)
			}
			rows, err := db.Query(tc.q)
			if err == nil {
				for rows.Next() {
				}
				if rErr := rows.Err(); rErr != nil {
					err = rErr
				}
				_ = rows.Close()
			}
			if err == nil {
				t.Fatalf("expected error from discarded row evaluated by LATERAL join, got nil")
			}
		})
	}

	// 3-part path public.r.rn in a JOIN must not be matched as the CTE rank slot.
	threePartQ := `WITH ranked AS (
		SELECT id, grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id ASC) AS rn
		FROM rn_lat
	)
	SELECT r.id
	FROM ranked r
	INNER JOIN rn_lat public ON public.id = r.id
	WHERE public.r.rn <= 1`
	tpParsed, err := Parse(threePartQ)
	if err != nil {
		t.Fatalf("Parse three-part query: %v", err)
	}
	tpStmt := tpParsed.(*SelectStmt)
	if _, matched := matchSingleRowNumberCTE(tpStmt, len(tpStmt.With)-1, nil); matched {
		t.Fatalf("matchSingleRowNumberCTE unexpectedly matched 3-part public.r.rn in JOIN")
	}
}

func TestRowNumberTopK_BoundedMemoryParityAndTieBreak(t *testing.T) {
	const numParts = 4
	const rowsPerPart = 2500
	totalRows := numParts * rowsPerPart

	tbl := newMemTable([]string{"p", "score", "id"})
	tbl.rows = make([][]query.Value, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		p := fmt.Sprintf("p%d", i%numParts)
		// Force frequent ties to prove ascending input-row tie-breaking parity.
		score := int64((i * 13) % 50)
		tbl.rows = append(tbl.rows, []query.Value{
			query.StringValue(p),
			query.Int64Value(score),
			query.Int64Value(int64(i)),
		})
	}

	we := &WindowExpr{
		Func: &FuncExpr{Name: "ROW_NUMBER"},
		Over: &WindowSpec{
			PartitionBy: []Expr{&IdentExpr{Parts: []string{"p"}}},
			OrderBy: []OrderByItem{
				{Expr: &IdentExpr{Parts: []string{"score"}}, Desc: true},
			},
		},
	}

	// Clone table for reference full-window execution.
	refTbl := newMemTable(append([]string(nil), tbl.columns...))
	refTbl.rows = append([][]query.Value(nil), tbl.rows...)
	plan := newWindowEvalPlan(refTbl.colIndex)
	plan.exprs = []*WindowExpr{we}
	plan.names = []string{"__win_0"}
	if err := evalWindows(refTbl, plan, nil, &memBudget{limit: 64 << 20}); err != nil {
		t.Fatalf("ref evalWindows: %v", err)
	}
	var want [][]query.Value
	for _, r := range refTbl.rows {
		if r[3].Kind == query.KindInt64 && r[3].I64 <= 3 {
			want = append(want, r)
		}
	}

	// Verify tight budget fails full evalWindows with ErrMemoryLimitExceeded...
	const tightLimit = int64(32 << 10)
	oomTbl := newMemTable(append([]string(nil), tbl.columns...))
	oomTbl.rows = append([][]query.Value(nil), tbl.rows...)
	oomPlan := newWindowEvalPlan(oomTbl.colIndex)
	oomPlan.exprs = []*WindowExpr{we}
	oomPlan.names = []string{"__win_0"}
	if err := evalWindows(oomTbl, oomPlan, nil, &memBudget{limit: tightLimit}); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected full evalWindows to hit ErrMemoryLimitExceeded under %d bytes, got %v", tightLimit, err)
	}

	// ...while bounded evalRowNumberTopK succeeds cleanly under the same budget!
	topKBuf := &memBudget{limit: tightLimit}
	if err := evalRowNumberTopK(context.Background(), tbl, we, "__win_0", 3, nil, topKBuf); err != nil {
		t.Fatalf("evalRowNumberTopK failed under %d bytes: %v", tightLimit, err)
	}
	if len(tbl.rows) != numParts*3 {
		t.Fatalf("got %d rows, want %d", len(tbl.rows), numParts*3)
	}

	// Compare exact surviving row sets (including exact stable tie-breaking).
	wantMap := make(map[string]int64, len(want))
	for _, r := range want {
		key := fmt.Sprintf("%s|%d|%d", r[0].AsString(), r[1].I64, r[2].I64)
		wantMap[key] = r[3].I64
	}
	gotMap := make(map[string]int64, len(tbl.rows))
	for _, r := range tbl.rows {
		key := fmt.Sprintf("%s|%d|%d", r[0].AsString(), r[1].I64, r[2].I64)
		gotMap[key] = r[3].I64
	}
	if !reflect.DeepEqual(gotMap, wantMap) {
		t.Fatalf("Top-K heap rows/rn mismatch:\ngot:  %v\nwant: %v", gotMap, wantMap)
	}
}
