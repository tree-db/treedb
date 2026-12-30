package sql

import "testing"

func TestSelectStmtNeedsExtended(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		sql  string
		want bool
	}{
		// Eligible for native columnar fast path:
		{
			name: "simple_select",
			sql:  `SELECT id, val FROM t WHERE val > 10`,
			want: false,
		},
		{
			name: "literal_plus_count_star",
			sql:  `SELECT 'with_hash' AS flag, COUNT(*) AS cnt FROM hits WHERE WithHash = 1`,
			want: false,
		},
		{
			name: "multi_literal_count_and_count_distinct",
			sql:  `SELECT 1 AS stage_no, 'landed' AS stage, COUNT(*) AS hits_cnt, COUNT(DISTINCT UserID) AS users FROM hits WHERE IsRefresh = 0 AND DontCountHits = 0`,
			want: false,
		},
		{
			name: "groupby_no_agg",
			sql:  `SELECT UserID FROM hits WHERE EventDate < '2013-07-16' GROUP BY UserID`,
			want: false,
		},
		{
			name: "select_distinct",
			sql:  `SELECT DISTINCT UserID FROM hits WHERE WithHash = 1`,
			want: false,
		},
		{
			name: "simple_inner_join",
			sql:  `SELECT a.id, b.val FROM a INNER JOIN b ON a.id = b.id`,
			want: false,
		},
		{
			name: "simple_left_join",
			sql:  `SELECT a.id, b.val FROM a LEFT JOIN b ON a.id = b.id`,
			want: false,
		},

		// Must stay HasExtended = true:
		{
			name: "literal_select_no_from",
			sql:  `SELECT 1, 'a'`,
			want: true,
		},
		{
			name: "with_cte",
			sql:  `WITH c AS (SELECT 1 AS x) SELECT x FROM c`,
			want: true,
		},
		{
			name: "values_source",
			sql:  `VALUES (1, 'a')`,
			want: true,
		},
		{
			name: "from_subquery",
			sql:  `SELECT x FROM (SELECT 1 AS x) sub`,
			want: true,
		},
		{
			name: "table_func",
			sql:  `SELECT g FROM generate_series(1, 3) AS g`,
			want: true,
		},
		{
			name: "window_function",
			sql:  `SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM t`,
			want: true,
		},
		{
			name: "scalar_subquery_select",
			sql:  `SELECT (SELECT MAX(val) FROM t) FROM t`,
			want: true,
		},
		{
			name: "where_exists",
			sql:  `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id)`,
			want: true,
		},
		{
			name: "where_in_subquery",
			sql:  `SELECT id FROM t WHERE id IN (SELECT id FROM u)`,
			want: true,
		},
		{
			name: "right_join",
			sql:  `SELECT a.id FROM a RIGHT JOIN b ON a.id = b.id`,
			want: true,
		},
		{
			name: "full_join",
			sql:  `SELECT a.id FROM a FULL JOIN b ON a.id = b.id`,
			want: true,
		},
		{
			name: "cross_join",
			sql:  `SELECT a.id FROM a CROSS JOIN b`,
			want: true,
		},
		{
			name: "comma_join",
			sql:  `SELECT a.id FROM a, b`,
			want: true,
		},
		{
			name: "extra_joins",
			sql:  `SELECT a.id FROM a JOIN b ON a.id = b.id JOIN c ON b.id = c.id`,
			want: true,
		},
		{
			name: "general_join_on_expr",
			sql:  `SELECT a.id FROM a JOIN b ON a.id = b.id AND b.flag = 1`,
			want: true,
		},
		{
			name: "lateral_join",
			sql:  `SELECT a.id, l.v FROM a, LATERAL (SELECT a.id AS v) l`,
			want: true,
		},
		{
			name: "qualified_star",
			sql:  `SELECT t.* FROM t`,
			want: true,
		},
		{
			name: "string_agg",
			sql:  `SELECT STRING_AGG(name, ',') FROM t`,
			want: true,
		},
		{
			name: "root_alias_json_extract_arrow",
			sql:  `SELECT d->>'name' FROM docs d`,
			want: true,
		},
		{
			name: "root_alias_json_extract_func",
			sql:  `SELECT JSON_EXTRACT(d, '$.name') FROM docs d`,
			want: true,
		},
		{
			name: "setop_root",
			sql:  `SELECT id FROM t UNION ALL SELECT id FROM u`,
			want: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			stmt, ok := raw.(*SelectStmt)
			if !ok {
				t.Fatalf("Parse(%q) returned %T, want *SelectStmt", tc.sql, raw)
			}
			got := selectStmtNeedsExtended(stmt)
			if got != tc.want {
				t.Fatalf("selectStmtNeedsExtended(%q) = %v, want %v", tc.sql, got, tc.want)
			}
		})
	}

	t.Run("setop_lhs_stripped_and_rhs_hoisted_order_by", func(t *testing.T) {
		t.Parallel()
		raw, err := Parse(`
			SELECT 'a' AS flag, COUNT(*) AS cnt FROM hits WHERE WithHash = 1
			UNION ALL
			SELECT 'b', COUNT(*) FROM hits WHERE IsDownload = 1
			ORDER BY cnt + (SELECT 0)`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		stmt := raw.(*SelectStmt)
		if !stmt.HasExtended {
			t.Fatalf("set-op root should have HasExtended=true")
		}
		lhs := *stmt
		lhs.setOp = nil
		lhs.With = nil
		if selectStmtNeedsExtended(&lhs) {
			t.Fatalf("stripped LHS branch should not need extended executor")
		}
		if len(stmt.setOp.branches) != 1 {
			t.Fatalf("branches = %d, want 1", len(stmt.setOp.branches))
		}
		rhs := stmt.setOp.branches[0].rhs
		if rhs.HasExtended {
			t.Fatalf("RHS branch after hoisting extended ORDER BY should have HasExtended=false")
		}
		if selectStmtNeedsExtended(rhs) {
			t.Fatalf("selectStmtNeedsExtended(rhs) = true, want false")
		}
	})
}
