package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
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

func TestQ007_ColumnarTop1_ZonePreds_PreFilter_AndSpillParity(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE hits_q007 (
		UserID INT NOT NULL,
		EventTime INT NOT NULL,
		WatchID INT NOT NULL,
		TraficSourceID INT NOT NULL,
		EventDate TEXT NOT NULL
	) ENGINE = column`)

	const numUsers = 600
	var vals []string
	wantSrc := make(map[int64]int64, numUsers)
	wantCnt := make(map[int64]int64, numUsers)
	for u := 0; u < numUsers; u++ {
		// Out-of-range row (before 2013-07-01) with smaller EventTime — must be filtered out!
		vals = append(vals, fmt.Sprintf("(%d, 1, 1, 99999, '2013-06-30')", u))
		// Two in-range rows with tied EventTime broken by WatchID ASC!
		vals = append(vals, fmt.Sprintf("(%d, 100, 50, %d, '2013-07-03')", u, u*10+2))
		vals = append(vals, fmt.Sprintf("(%d, 100, 10, %d, '2013-07-05')", u, u*10+1))
		// Out-of-range row (after 2013-07-07) — must be filtered out!
		vals = append(vals, fmt.Sprintf("(%d, 0, 0, 88888, '2013-07-08')", u))
		wantSrc[int64(u)] = int64(u*10 + 1)
		wantCnt[int64(u)] = 2
	}
	for i := 0; i < len(vals); i += 200 {
		end := i + 200
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO hits_q007 (UserID, EventTime, WatchID, TraficSourceID, EventDate) VALUES `+strings.Join(vals[i:end], ", "))
	}

	q007 := `WITH
		firsts AS (
			SELECT UserID, TraficSourceID,
				ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
			FROM hits_q007
			WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
		),
		utot AS (
			SELECT UserID, COUNT(*) AS cnt
			FROM hits_q007
			WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
			GROUP BY UserID
		)
	SELECT f.UserID, f.TraficSourceID, u.cnt
	FROM firsts f
	JOIN utot u ON f.UserID = u.UserID
	WHERE f.rn = 1
	ORDER BY f.UserID ASC`

	var spilledBytes, spilledChunks atomic.Int64
	spillFn := func(b, c int64) {
		spilledBytes.Add(b)
		spilledChunks.Add(c)
	}
	prevSpillHook := testCB1B4TopKSpillHook.Swap(&spillFn)
	t.Cleanup(func() { testCB1B4TopKSpillHook.Store(prevSpillHook) })

	beforeDirs, _ := filepath.Glob(filepath.Join(os.TempDir(), "treedb-win-topk-*"))
	beforeColHits := windowTopKColumnarHits.Load()
	beforeZones := windowTopKZonePredsCount.Load()
	beforePre := windowTopKPreFilterActive.Load()
	rawLoads := cb1b4TrackRawLoads(t)

	// Full q007 CTE+JOIN under 1 MiB budget (firsts + utot + JOIN + ORDER BY).
	got := cb1b4QueryRowsWithOpts(t, mgr, q007, query.QueryOptions{MaxMemoryBytes: 1 << 20})
	if len(got) != numUsers {
		t.Fatalf("q007 row count: got %d, want %d", len(got), numUsers)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q007: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	if windowTopKColumnarHits.Load()-beforeColHits <= 0 {
		t.Fatalf("q007: expected windowTopKColumnarHits increment")
	}
	if windowTopKZonePredsCount.Load()-beforeZones < 2 {
		t.Fatalf("q007: expected >=2 EventDate ZonePredicates, got delta=%d", windowTopKZonePredsCount.Load()-beforeZones)
	}
	if windowTopKPreFilterActive.Load()-beforePre <= 0 {
		t.Fatalf("q007: expected PreFilterGranule activation")
	}
	for i, r := range got {
		uid := r[0].(int64)
		src := r[1].(int64)
		cnt := r[2].(int64)
		if uid != int64(i) || src != wantSrc[uid] || cnt != wantCnt[uid] {
			t.Fatalf("q007 row %d mismatch: got %v, want [%d %d %d]", i, r, uid, wantSrc[uid], wantCnt[uid])
		}
	}

	// Tight 384 KiB budget on q007 firsts Top-1 query (spillTrigger=48 KiB < ~57.6 KiB
	// typed reducer bytes) forces internal/queryspill.Store partition spilling with zero
	// raw loads and zero leaked spill dirs.
	rawLoads.Store(0)
	spilledBytes.Store(0)
	spilledChunks.Store(0)
	q007Spill := `SELECT UserID, TraficSourceID FROM (
		SELECT UserID, TraficSourceID,
			ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
		FROM hits_q007
		WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
	) r WHERE r.rn = 1`
	spillRows := cb1b4QueryRowsWithOpts(t, mgr, q007Spill, query.QueryOptions{MaxMemoryBytes: 384 << 10})
	if len(spillRows) != numUsers {
		t.Fatalf("q007 spill row count: got %d, want %d", len(spillRows), numUsers)
	}
	if n := rawLoads.Load(); n != 0 {
		t.Fatalf("q007 spill: expected 0 raw loadCollectionToMemTable calls, got %d", n)
	}
	if spilledBytes.Load() <= 0 || spilledChunks.Load() <= 0 {
		t.Fatalf("q007 spill: expected spill activity under 384 KiB budget, got bytes=%d chunks=%d", spilledBytes.Load(), spilledChunks.Load())
	}
	for _, r := range spillRows {
		uid := r[0].(int64)
		src := r[1].(int64)
		if src != wantSrc[uid] {
			t.Fatalf("q007 spill user %d mismatch: got %d, want %d", uid, src, wantSrc[uid])
		}
	}
	afterDirs, _ := filepath.Glob(filepath.Join(os.TempDir(), "treedb-win-topk-*"))
	if len(afterDirs) > len(beforeDirs) {
		t.Fatalf("q007: leaked spill dirs: before=%d after=%d", len(beforeDirs), len(afterDirs))
	}
}

func TestWindowTopK_ReducerShouldAcceptAndCloneIntoAccounting(t *testing.T) {
	orderBy := []OrderByItem{{Expr: &IdentExpr{Parts: []string{"s"}}, Desc: false}}
	red := newCB1B4TopKReducer(windowTopKRowNumber, 1, orderBy, true, true)
	var tracked int64
	charge := func(d int64) error {
		tracked += d
		return nil
	}
	release := func(d int64) {
		tracked -= d
	}

	// Insert long string payload.
	longStr := strings.Repeat("a", 200)
	if err := red.add([]query.Value{query.Int64Value(1)}, []query.Value{query.Int64Value(50)}, 1, []query.Value{query.StringValue(longStr)}, charge, release); err != nil {
		t.Fatalf("add 1: %v", err)
	}
	// Worse candidate must be rejected by shouldAccept with zero memory delta.
	before := tracked
	if _, _, accept := red.shouldAccept([]query.Value{query.Int64Value(1)}, []query.Value{query.Int64Value(60)}, 2); accept {
		t.Fatalf("expected worse candidate to be rejected by shouldAccept")
	}
	if tracked != before {
		t.Fatalf("expected tracked unchanged after reject")
	}
	// Better candidate with shorter string must replace in-place and release delta symmetrically.
	if err := red.add([]query.Value{query.Int64Value(1)}, []query.Value{query.Int64Value(10)}, 3, []query.Value{query.StringValue("ok")}, charge, release); err != nil {
		t.Fatalf("add 3: %v", err)
	}
	if tracked != red.bytesUsed {
		t.Fatalf("tracked/bytesUsed mismatch after shrink: tracked=%d bytesUsed=%d", tracked, red.bytesUsed)
	}
	// Verify winning payload is owned and equals "ok".
	var got string
	_ = red.emitPartition(&red.parts[0], func(en cb1b4TopKEntry, rank int64) error {
		if rank != 1 || en.seq != 3 {
			t.Fatalf("unexpected winner: rank=%d seq=%d", rank, en.seq)
		}
		got = en.payload[0].AsString()
		return nil
	})
	if got != "ok" {
		t.Fatalf("got payload %q, want %q", got, "ok")
	}
}

func TestWindowTopK_ZonePredsStopAtFirstFallibleConjunct(t *testing.T) {
	colMap := map[string]collections.ColumnStoreColumn{
		"divisor": {Name: "divisor", ValueType: collections.ColumnStoreValueInt64},
		"k":       {Name: "k", ValueType: collections.ColumnStoreValueInt64},
	}
	schemaTbl := newMemTable([]string{"divisor", "k"})

	// 1. Fallible conjunct first (1 / divisor > 0 and mod(1, divisor) = 0):
	//    must NOT extract k = 999 zone predicate.
	fallibleFirst := cb1b4ParseSelect(t, `SELECT k FROM t WHERE 1 / divisor > 0 AND k = 999`).Where
	if preds := cb1b9ExtractTopKZonePredicates(fallibleFirst, colMap, "t", "t", schemaTbl, nil); len(preds) != 0 {
		t.Fatalf("expected 0 zone preds when fallible conjunct leads, got %+v", preds)
	}
	modFirst := cb1b4ParseSelect(t, `SELECT k FROM t WHERE mod(1, divisor) = 0 AND k = 999`).Where
	if preds := cb1b9ExtractTopKZonePredicates(modFirst, colMap, "t", "t", schemaTbl, nil); len(preds) != 0 {
		t.Fatalf("expected 0 zone preds when mod(1, divisor) leads, got %+v", preds)
	}

	// 2. Infallible conjunct first ahead of fallible conjunct: must keep
	//    RequireNoNullsToPrune == true and stop before the fallible conjunct.
	leadingSafe := cb1b4ParseSelect(t, `SELECT k FROM t WHERE k = 999 AND 1 / divisor > 0`).Where
	preds := cb1b9ExtractTopKZonePredicates(leadingSafe, colMap, "t", "t", schemaTbl, nil)
	if len(preds) != 1 || preds[0].Column != "k" || preds[0].Op != collections.ColumnZoneOpEq || preds[0].IntVal != 999 || !preds[0].RequireNoNullsToPrune {
		t.Fatalf("expected single RequireNoNullsToPrune zone pred for k=999, got %+v", preds)
	}

	// 3. End-to-end SQL on non-null columnar granule with divisor=0 and k=1:
	//    mod(1, divisor) = 0 must still raise division-by-zero error instead of
	//    pruning the granule via trailing k = 999.
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()
	cb1b4ExecMust(t, db, `CREATE TABLE topk_divzero (
		p INT NOT NULL,
		s INT NOT NULL,
		k INT NOT NULL,
		divisor INT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO topk_divzero (p, s, k, divisor) VALUES (1, 10, 1, 0), (1, 20, 2, 1)`)

	q := `SELECT p, s FROM (
		SELECT p, s, ROW_NUMBER() OVER (PARTITION BY p ORDER BY s ASC) AS rn
		FROM topk_divzero
		WHERE mod(1, divisor) = 0 AND k = 999
	) r WHERE r.rn = 1`
	parsed, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, parsed.(*SelectStmt))
	if err != nil {
		t.Fatalf("resolveSelect: %v", err)
	}
	beforeCol := windowTopKColumnarHits.Load()
	beforeZones := windowTopKZonePredsCount.Load()
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		mgr:    mgr,
		opts:   query.QueryOptions{MaxMemoryBytes: 2 << 20},
		budget: newMemBudget(query.QueryOptions{MaxMemoryBytes: 2 << 20}),
		ctes:   make(map[string]*memTable),
	}
	if _, err := ec.evalSelect(resolved, nil); err == nil {
		t.Fatalf("expected error when mod(1, divisor) = 0 precedes k = 999, got nil")
	}
	if windowTopKColumnarHits.Load()-beforeCol <= 0 {
		t.Fatalf("expected columnar Top-K path to execute")
	}
	if windowTopKZonePredsCount.Load()-beforeZones != 0 {
		t.Fatalf("expected 0 zone preds extracted after fallible conjunct, got %d", windowTopKZonePredsCount.Load()-beforeZones)
	}
}

func TestWindowTopK_FlushToSpillStoreEvictsIdleEmptyBuffers(t *testing.T) {
	orderBy := []OrderByItem{{Expr: &IdentExpr{Parts: []string{"s"}}, Desc: false}}
	red := newCB1B4TopKReducer(windowTopKRowNumber, 1, orderBy, true, true)
	const numParts = 4

	// Insert keys spanning all 4 hash buckets with small payloads that flush
	// buffers (leaving idle empty buffers with bufCaps[i] > 0) followed by one
	// larger payload that requires reclaiming capacity held by empty buffers.
	bigKey := -1
	bigBucket := -1
	smallCount := 0
	for k := 0; k < 200; k++ {
		b := int(query.HashValueTuple([]query.Value{query.Int64Value(int64(k))}) % uint64(numParts))
		if b == 0 && bigKey < 0 && k > 20 {
			bigKey = k
			bigBucket = b
			continue
		}
		if err := red.add(
			[]query.Value{query.Int64Value(int64(k))},
			[]query.Value{query.Int64Value(int64(k))},
			uint64(k),
			[]query.Value{query.StringValue(strings.Repeat("a", 240))},
			nil,
			nil,
		); err != nil {
			t.Fatalf("add small %d: %v", k, err)
		}
		smallCount++
		if smallCount >= 16 && bigKey >= 0 {
			break
		}
	}
	if bigKey < 0 || bigBucket < 0 {
		t.Fatalf("failed to pick big key")
	}
	if err := red.add(
		[]query.Value{query.Int64Value(int64(bigKey))},
		[]query.Value{query.Int64Value(int64(bigKey))},
		uint64(bigKey),
		[]query.Value{query.StringValue(strings.Repeat("z", 1200))},
		nil,
		nil,
	); err != nil {
		t.Fatalf("add big: %v", err)
	}

	var curMem, pkMem atomic.Int64
	// Tight maxMem (2048 B -> chunkFlushBytes = 512 B): 4 x 512 B buffers would
	// hit 2048 B, so when the 1200 B record needs room in its bucket, flushed
	// empty buffers with retained capacity MUST be evicted to succeed.
	const maxMem = 2048
	store := queryspill.NewWithMaxOpen(
		numParts,
		numParts,
		maxMem,
		&curMem,
		&pkMem,
		"",
		queryspill.WithTempDirPrefix("treedb-win-topk-evict-*"),
		queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
	)
	defer store.Close()

	if err := red.flushToSpillStore(store, numParts, 1, 1, 1, &curMem, &pkMem, maxMem, 0); err != nil {
		t.Fatalf("flushToSpillStore failed under tight budget requiring empty-buffer eviction: %v", err)
	}
	if got := curMem.Load(); got != 0 {
		t.Fatalf("expected curMem == 0 after flushToSpillStore return, got %d", got)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	totalRecs := 0
	var scratch []byte
	for p := 0; p < numParts; p++ {
		if !store.HasSpilled(p) {
			continue
		}
		if err := store.ForEachChunk(context.Background(), p, &scratch, func(_ []byte, recs int) error {
			totalRecs += recs
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk(%d): %v", p, err)
		}
		store.ReleasePartition(p)
	}
	if totalRecs != smallCount+1 {
		t.Fatalf("record count mismatch: got %d, want %d", totalRecs, smallCount+1)
	}
}

func TestCB1B16_TypedParallelInt64Top1_ParityAndSpill(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE cb1b16_items (
		part_id BIGINT,
		ord0 BIGINT,
		ord1 BIGINT,
		pay_i BIGINT,
		pay_f DOUBLE PRECISION,
		pay_b BOOLEAN,
		ed TEXT
	) ENGINE = column`)

	seed := []string{
		// Partition 0 (must NEVER collide with NULL partition!)
		`(0, 100, 20, 10, 1.5, true, '2013-07-02')`,
		`(0, 100, 10, 11, 2.5, false, '2013-07-03')`, // wins ASC on ord1 tie-break
		`(0, 200, 5, 12, -3.25, true, '2013-07-04')`, // wins DESC on ord0
		`(0, 1, 1, 999, 9.9, true, '2013-06-30')`,    // filtered out by EventDate
		// Partition 1 with NULL ord0 / ord1 and NULL payloads
		`(1, NULL, 50, 21, NULL, NULL, '2013-07-02')`,
		`(1, 50, NULL, NULL, 4.5, false, '2013-07-03')`,
		`(1, 50, 10, 23, 5.5, true, '2013-07-04')`,
		`(1, 80, 1, 24, 6.5, false, '2013-07-05')`,
		// Partition -5 (negative int64 key)
		`(-5, -100, -2, -10, -0.5, false, '2013-07-01')`,
		`(-5, -100, -5, -11, -1.5, true, '2013-07-07')`,
		`(-5, 0, 0, 0, 0.0, false, '2013-07-08')`, // filtered out
		// NULL partition (separate from 0!)
		`(NULL, 30, 2, 101, 7.5, true, '2013-07-02')`,
		`(NULL, 30, 1, 102, 8.5, false, '2013-07-03')`,
		`(NULL, NULL, 9, 103, NULL, NULL, '2013-07-04')`,
	}
	cb1b4ExecMust(t, db, `INSERT INTO cb1b16_items (part_id, ord0, ord1, pay_i, pay_f, pay_b, ed) VALUES `+strings.Join(seed, ", "))

	runCompare := func(t *testing.T, label, q string, opts query.QueryOptions) {
		t.Helper()
		testDisableTypedInt64Top1.Store(true)
		want := cb1b4QueryRowsWithOpts(t, mgr, q, opts)
		testDisableTypedInt64Top1.Store(false)

		before := windowTopKTypedInt64Top1Hits.Load()
		got := cb1b4QueryRowsWithOpts(t, mgr, q, opts)
		if windowTopKTypedInt64Top1Hits.Load() <= before {
			t.Fatalf("%s: expected typed parallel int64 Top-1 path to activate", label)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s parity mismatch:\ngot:  %v\nwant: %v", label, got, want)
		}
	}

	t.Run("asc_desc_nulls_ordering_and_payload_types", func(t *testing.T) {
		opts := query.QueryOptions{Workers: 4}
		cases := []struct {
			name string
			q    string
		}{
			{
				name: "two_key_asc_default_nulls_last",
				q: `SELECT part_id, pay_i, pay_f, pay_b FROM (
					SELECT part_id, pay_i, pay_f, pay_b,
						ROW_NUMBER() OVER (PARTITION BY part_id ORDER BY ord0 ASC, ord1 ASC) AS rn
					FROM cb1b16_items
					WHERE ed >= '2013-07-01' AND ed <= '2013-07-07'
				) r WHERE rn = 1 ORDER BY part_id ASC NULLS LAST`,
			},
			{
				name: "two_key_desc_default_nulls_first",
				q: `SELECT part_id, pay_i, pay_f, pay_b FROM (
					SELECT part_id, pay_i, pay_f, pay_b,
						ROW_NUMBER() OVER (PARTITION BY part_id ORDER BY ord0 DESC, ord1 DESC) AS rn
					FROM cb1b16_items
					WHERE ed >= '2013-07-01' AND ed <= '2013-07-07'
				) r WHERE rn = 1 ORDER BY part_id ASC NULLS LAST`,
			},
			{
				name: "two_key_desc_nulls_last_then_asc_nulls_first",
				q: `SELECT part_id, pay_i, pay_f, pay_b FROM (
					SELECT part_id, pay_i, pay_f, pay_b,
						ROW_NUMBER() OVER (PARTITION BY part_id ORDER BY ord0 DESC NULLS LAST, ord1 ASC NULLS FIRST) AS rn
					FROM cb1b16_items
					WHERE ed >= '2013-07-01' AND ed <= '2013-07-07'
				) r WHERE rn = 1 ORDER BY part_id ASC NULLS LAST`,
			},
			{
				name: "one_key_asc_nulls_first_no_where",
				q: `SELECT part_id, ord0 FROM (
					SELECT part_id, ord0,
						ROW_NUMBER() OVER (PARTITION BY part_id ORDER BY ord0 ASC NULLS FIRST) AS rn
					FROM cb1b16_items
				) r WHERE rn = 1 ORDER BY part_id ASC NULLS LAST`,
			},
			{
				name: "where_between_and_is_not_null",
				q: `SELECT part_id, pay_i FROM (
					SELECT part_id, pay_i,
						ROW_NUMBER() OVER (PARTITION BY part_id ORDER BY ord0 ASC, ord1 ASC) AS rn
					FROM cb1b16_items
					WHERE ed BETWEEN '2013-07-01' AND '2013-07-07' AND ord0 IS NOT NULL
				) r WHERE rn = 1 ORDER BY part_id ASC NULLS LAST`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				runCompare(t, tc.name, tc.q, opts)
			})
		}
	})

	t.Run("unsigned_uint64_order_and_partition_keys", func(t *testing.T) {
		// 1. Direct unit test of unsigned comparison above MaxInt64 (full 0..MaxUint64 range).
		highBit := int64(-6) // uint64(18446744073709551610) > MaxInt64
		curHigh := typedTop1Entry{ord0: highBit}
		ascSpec := typedTop1OrderSpec{nOrd: 1, unsigned0: true, desc0: false, nullsLast0: true}
		descSpec := typedTop1OrderSpec{nOrd: 1, unsigned0: true, desc0: true, nullsLast0: false}
		if !typedTop1BetterVals(5, 0, 0, &curHigh, &ascSpec) {
			t.Fatalf("unsigned ASC: 5 must beat uint64(18446744073709551610)")
		}
		if typedTop1BetterVals(5, 0, 0, &curHigh, &descSpec) {
			t.Fatalf("unsigned DESC: uint64(18446744073709551610) must beat 5")
		}

		// 2. End-to-end columnar UBIGINT table (<= MaxInt64 values supported by
		// ScanProjectedColumnsParallel) verifying activation and parity.
		cb1b4ExecMust(t, db, `CREATE TABLE cb1b16_u64 (
			uk UBIGINT NOT NULL,
			uo UBIGINT NOT NULL,
			pv BIGINT NOT NULL
		) ENGINE = column`)
		cb1b4ExecMust(t, db, `INSERT INTO cb1b16_u64 (uk, uo, pv) VALUES
			(4294967295, 4294967295, 99),
			(4294967295, 5, 42),
			(1, 1000000000000, 77),
			(1, 10, 11)`)
		qAsc := `SELECT uk, pv FROM (
			SELECT uk, pv, ROW_NUMBER() OVER (PARTITION BY uk ORDER BY uo ASC) AS rn
			FROM cb1b16_u64
		) r WHERE rn = 1 ORDER BY uk ASC`
		qDesc := `SELECT uk, pv FROM (
			SELECT uk, pv, ROW_NUMBER() OVER (PARTITION BY uk ORDER BY uo DESC) AS rn
			FROM cb1b16_u64
		) r WHERE rn = 1 ORDER BY uk ASC`
		runCompare(t, "u64_asc", qAsc, query.QueryOptions{Workers: 2})
		runCompare(t, "u64_desc", qDesc, query.QueryOptions{Workers: 2})
	})

	t.Run("parallel_multi_worker_spill_zero_leaks_and_q007_cte_join", func(t *testing.T) {
		cb1b4ExecMust(t, db, `CREATE TABLE cb1b16_q007_big (
			UserID BIGINT NOT NULL,
			EventTime BIGINT NOT NULL,
			WatchID BIGINT NOT NULL,
			TraficSourceID INT NOT NULL,
			EventDate TEXT NOT NULL
		) ENGINE = column`)

		const numUsers = 2400
		var vals []string
		for u := 0; u < numUsers; u++ {
			vals = append(vals,
				fmt.Sprintf("(%d, 10, 1, 999, '2013-06-30')", u),
				fmt.Sprintf("(%d, 1000, %d, %d, '2013-07-02')", u, 500+u, (u%7)+1),
				fmt.Sprintf("(%d, 1000, %d, %d, '2013-07-04')", u, 100+u, (u%5)+10),
				fmt.Sprintf("(%d, 2000, %d, %d, '2013-07-06')", u, 50+u, (u%3)+20),
			)
			if len(vals) >= 400 {
				cb1b4ExecMust(t, db, `INSERT INTO cb1b16_q007_big (UserID, EventTime, WatchID, TraficSourceID, EventDate) VALUES `+strings.Join(vals, ", "))
				vals = vals[:0]
			}
		}
		if len(vals) > 0 {
			cb1b4ExecMust(t, db, `INSERT INTO cb1b16_q007_big (UserID, EventTime, WatchID, TraficSourceID, EventDate) VALUES `+strings.Join(vals, ", "))
		}

		var spilledBytes, spilledChunks atomic.Int64
		spillFn := func(b, c int64) {
			spilledBytes.Add(b)
			spilledChunks.Add(c)
		}
		prevSpill := testCB1B4TopKSpillHook.Swap(&spillFn)
		t.Cleanup(func() { testCB1B4TopKSpillHook.Store(prevSpill) })

		beforeDirs, _ := filepath.Glob(filepath.Join(os.TempDir(), "treedb-win-topk-*"))
		rawLoads := cb1b4TrackRawLoads(t)

		qTop1 := `SELECT UserID, TraficSourceID FROM (
			SELECT UserID, TraficSourceID,
				ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
			FROM cb1b16_q007_big
			WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
		) r WHERE r.rn = 1 ORDER BY UserID ASC`

		testDisableTypedInt64Top1.Store(true)
		wantTop1 := cb1b4QueryRowsWithOpts(t, mgr, qTop1, query.QueryOptions{Workers: 1})
		testDisableTypedInt64Top1.Store(false)

		rawLoads.Store(0)
		spilledBytes.Store(0)
		spilledChunks.Store(0)
		beforeTyped := windowTopKTypedInt64Top1Hits.Load()
		// 1.5 MiB with 4 workers -> spillTrigger=192 KiB < ~230 KiB (2400*96 B),
		// exercising concurrent multi-worker queryspill flushes under -race while
		// leaving room for the 2400 boxed inner + outer ORDER BY rows.
		gotTop1 := cb1b4QueryRowsWithOpts(t, mgr, qTop1, query.QueryOptions{MaxMemoryBytes: 1536 << 10, Workers: 4})
		if windowTopKTypedInt64Top1Hits.Load() <= beforeTyped {
			t.Fatalf("expected typed parallel Top-1 activation on spill test")
		}
		if rawLoads.Load() != 0 {
			t.Fatalf("expected 0 raw loads, got %d", rawLoads.Load())
		}
		if spilledBytes.Load() <= 0 || spilledChunks.Load() <= 0 {
			t.Fatalf("expected queryspill activity under 192 KiB / 4 workers, got bytes=%d chunks=%d", spilledBytes.Load(), spilledChunks.Load())
		}
		if !reflect.DeepEqual(gotTop1, wantTop1) {
			t.Fatalf("spilled parallel Top-1 parity mismatch: got %d rows, want %d rows", len(gotTop1), len(wantTop1))
		}

		// Exact q007 CTE+JOIN feeding spillRowCollector / ec.spilledCTEs under 384 KiB.
		q007Full := `WITH
			firsts AS (
				SELECT UserID, TraficSourceID,
					ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
				FROM cb1b16_q007_big
				WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
			),
			utot AS (
				SELECT UserID, COUNT(*) AS cnt
				FROM cb1b16_q007_big
				WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
				GROUP BY UserID
			)
		SELECT f.TraficSourceID AS first_source, COUNT(*) AS users, AVG(u.cnt) AS avg_hits
		FROM firsts f
		JOIN utot u ON f.UserID = u.UserID
		WHERE f.rn = 1
		GROUP BY f.TraficSourceID
		ORDER BY users DESC, first_source ASC`
		runCompare(t, "q007_full_cte_join_384k", q007Full, query.QueryOptions{MaxMemoryBytes: 384 << 10, Workers: 4})

		afterDirs, _ := filepath.Glob(filepath.Join(os.TempDir(), "treedb-win-topk-*"))
		if len(afterDirs) > len(beforeDirs) {
			t.Fatalf("leaked spill dirs: before=%d after=%d", len(beforeDirs), len(afterDirs))
		}
	})
}

func BenchmarkCB1B16_TypedParallelInt64Top1_200k(b *testing.B) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr)
	b.Cleanup(func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = cleanupDB()
	})

	if _, err := db.Exec(`CREATE TABLE hits_bench (
		UserID BIGINT NOT NULL,
		EventTime BIGINT NOT NULL,
		WatchID BIGINT NOT NULL,
		TraficSourceID INT NOT NULL,
		EventDate TEXT NOT NULL
	) ENGINE = column`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}

	const totalRows = 200000
	const numUsers = 10000
	const batchSize = 4000
	col, err := mgr.OpenCollection("hits_bench")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, 0, batchSize)
	docs := make([][]byte, 0, batchSize)
	for i := 0; i < totalRows; i++ {
		uid := int64(i % numUsers)
		day := ((i / numUsers) % 10) + 1 // days 1..7 in range, 8..10 out of range
		et := int64(1372636800 + (totalRows - i))
		wid := int64(i)
		src := int64((i % 9) - 1)
		ids = append(ids, []byte(fmt.Sprintf("r-%06d", i)))
		docs = append(docs, []byte(fmt.Sprintf(
			`{"UserID":%d,"EventTime":%d,"WatchID":%d,"TraficSourceID":%d,"EventDate":"2013-07-%02d"}`,
			uid, et, wid, src, day,
		)))
		if len(ids) == batchSize {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				b.Fatalf("InsertBatch: %v", err)
			}
			ids, docs = ids[:0], docs[:0]
		}
	}

	q := `SELECT COUNT(*), SUM(TraficSourceID) FROM (
		SELECT UserID, TraficSourceID,
			ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime ASC, WatchID ASC) AS rn
		FROM hits_bench
		WHERE EventDate >= '2013-07-01' AND EventDate <= '2013-07-07'
	) r WHERE r.rn = 1`

	runBench := func(b *testing.B, disableTyped bool) {
		testDisableTypedInt64Top1.Store(disableTyped)
		b.Cleanup(func() { testDisableTypedInt64Top1.Store(false) })
		benchDB := OpenDB(mgr, WithWorkers(8))
		b.Cleanup(func() { _ = benchDB.Close() })
		// Warm up caches/column parts once before timing.
		var warmCnt, warmSum int64
		if err := benchDB.QueryRow(q).Scan(&warmCnt, &warmSum); err != nil {
			b.Fatalf("warmup QueryRow: %v", err)
		}
		if warmCnt != numUsers {
			b.Fatalf("warmup row count: got %d, want %d", warmCnt, numUsers)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var cnt, sum int64
			if err := benchDB.QueryRow(q).Scan(&cnt, &sum); err != nil {
				b.Fatalf("QueryRow: %v", err)
			}
			if cnt != numUsers {
				b.Fatalf("row count: got %d, want %d", cnt, numUsers)
			}
		}
	}

	b.Run("BoxedPath", func(b *testing.B) { runBench(b, true) })
	b.Run("TypedParallelPath", func(b *testing.B) { runBench(b, false) })
}
