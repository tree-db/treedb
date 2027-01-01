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
			name:      "rn_lte_zero_empty",
			wantMatch: true,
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
				_, matched = matchSingleRowNumberSubquery(stmt.From.Subquery, stmt.Where, stmt.From.Alias, stmt.From.ColumnAliases, nil)
			} else if len(stmt.With) > 0 {
				_, matched = matchSingleRowNumberCTE(stmt, stmt.With[len(stmt.With)-1], nil)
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
