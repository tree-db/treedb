package sql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func openFlattenTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	return mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

func parseSingleSelectForFlattenTest(t *testing.T, q string) *SelectStmt {
	t.Helper()
	stmt, err := Parse(q)
	if err != nil {
		t.Fatalf("Parse(%q): %v", q, err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", stmt)
	}
	return sel
}

func TestFlattenDerivedTables_ASTEligibilityAndImmutability(t *testing.T) {
	positive := []struct {
		name string
		sql  string
		want func(t *testing.T, orig, flat *SelectStmt)
	}{
		{
			name: "q009_cte_single_table_derived",
			sql: `WITH w AS (
				SELECT week_no, UserAgentMajor, UserAgentMinor, COUNT(DISTINCT UserID) AS users
				FROM (
					SELECT CAST(FLOOR(CAST(EXTRACT(DAY FROM EventDate) - 1 AS DOUBLE PRECISION) / 7) AS INTEGER) + 1 AS week_no,
						UserAgentMajor, UserAgentMinor, UserID
					FROM hits
					WHERE UserAgentMinor <> ''
				) x
				GROUP BY week_no, UserAgentMajor, UserAgentMinor
			), r AS (
				SELECT week_no, UserAgentMajor, UserAgentMinor, users,
					ROW_NUMBER() OVER (PARTITION BY week_no ORDER BY users DESC, UserAgentMajor, UserAgentMinor) AS rn
				FROM w
			)
			SELECT week_no, UserAgentMajor, UserAgentMinor, users, rn
			FROM r
			WHERE rn <= 3
			ORDER BY week_no, rn`,
			want: func(t *testing.T, orig, flat *SelectStmt) {
				if orig.With[0].Query.From.Subquery == nil {
					t.Fatalf("original AST was mutated")
				}
				w := flat.With[0].Query
				if w.From.Subquery != nil || w.From.Name != "hits" {
					t.Fatalf("expected CTE w to flatten to hits, got from=%+v", w.From)
				}
				if w.HasExtended {
					t.Fatalf("expected flattened CTE w to have HasExtended=false")
				}
				if w.Select[0].Alias != "week_no" {
					t.Fatalf("expected preserved alias week_no, got %q", w.Select[0].Alias)
				}
			},
		},
		{
			name: "q024_inner_scalar_subquery_where",
			sql: `SELECT age_band, band_order, COUNT(*) AS hits_cnt, COUNT(DISTINCT UserID) AS users,
				SUM(CASE WHEN IsOldCounter = 1 THEN 1 ELSE 0 END) AS old_counter_hits,
				AVG(HistoryLength) AS avg_history
			FROM (
				SELECT CASE WHEN Age = 0 THEN 0 WHEN Age < 18 THEN 1 WHEN Age < 25 THEN 2 WHEN Age < 35 THEN 3 WHEN Age < 45 THEN 4 ELSE 5 END AS band_order,
					CASE WHEN Age = 0 THEN 'unknown' WHEN Age < 18 THEN 'under_18' WHEN Age < 25 THEN '18_24' WHEN Age < 35 THEN '25_34' WHEN Age < 45 THEN '35_44' ELSE '45_plus' END AS age_band,
					UserID, IsOldCounter, HistoryLength
				FROM hits
				WHERE CounterID = (SELECT CounterID FROM hits GROUP BY CounterID ORDER BY COUNT(*) DESC, CounterID LIMIT 1)
			) t
			GROUP BY band_order, age_band
			ORDER BY band_order`,
			want: func(t *testing.T, orig, flat *SelectStmt) {
				if orig.From.Subquery == nil {
					t.Fatalf("original AST was mutated")
				}
				if flat.From.Subquery != nil || flat.From.Name != "hits" {
					t.Fatalf("expected q024 to flatten to hits, got from=%+v", flat.From)
				}
				if !flat.HasExtended {
					t.Fatalf("expected q024 to keep HasExtended=true for inner scalar subquery")
				}
			},
		},
		{
			name: "q032_native_fastpath",
			sql: `SELECT scheme, COUNT(*) AS hits_cnt, ROUND(AVG(ref_len), 1) AS avg_ref_len,
				SUM(has_query) AS with_query, COUNT(DISTINCT UserID) AS users
			FROM (
				SELECT CASE WHEN Referer = '' THEN 'none' WHEN Referer LIKE 'https://%' THEN 'https' WHEN Referer LIKE 'http://%' THEN 'http' ELSE 'other' END AS scheme,
					CHAR_LENGTH(Referer) AS ref_len,
					CASE WHEN Referer LIKE '%?%' THEN 1 ELSE 0 END AS has_query,
					UserID
				FROM hits
				WHERE EventDate >= '2013-07-15' AND EventDate <= '2013-07-21'
			) r
			GROUP BY scheme
			ORDER BY hits_cnt DESC, scheme`,
			want: func(t *testing.T, orig, flat *SelectStmt) {
				if flat.From.Subquery != nil || flat.From.Name != "hits" || flat.HasExtended {
					t.Fatalf("expected q032 to flatten to native hits query, got from=%+v hasExt=%v", flat.From, flat.HasExtended)
				}
				if flat.Select[0].Alias != "scheme" {
					t.Fatalf("expected preserved alias scheme, got %q", flat.Select[0].Alias)
				}
			},
		},
		{
			name: "q078_nested_window_over_flattened",
			sql: `SELECT NetMajor, width_band, pv, rn
			FROM (
				SELECT NetMajor, width_band, COUNT(*) AS pv,
					ROW_NUMBER() OVER (PARTITION BY NetMajor ORDER BY COUNT(*) DESC, width_band) AS rn
				FROM (
					SELECT NetMajor,
						CASE WHEN ResolutionWidth < 1024 THEN 'a_narrow' WHEN ResolutionWidth < 1440 THEN 'b_medium' WHEN ResolutionWidth < 1920 THEN 'c_wide' ELSE 'd_ultra' END AS width_band
					FROM hits
					WHERE ResolutionWidth > 0
				) s
				GROUP BY NetMajor, width_band
			) r
			WHERE rn <= 2
			ORDER BY NetMajor, rn`,
			want: func(t *testing.T, orig, flat *SelectStmt) {
				if flat.From.Subquery == nil {
					t.Fatalf("outer window derived table r must NOT be flattened")
				}
				r := flat.From.Subquery
				if r.From.Subquery != nil || r.From.Name != "hits" {
					t.Fatalf("expected inner derived table s inside r to flatten to hits, got from=%+v", r.From)
				}
				if orig.From.Subquery.From.Subquery == nil {
					t.Fatalf("original AST was mutated")
				}
			},
		},
		{
			name: "q083_native_no_inner_where",
			sql: `SELECT proto, has_query, COUNT(*) AS hits_cnt, AVG(url_len) AS avg_len, MAX(url_len) AS max_len
			FROM (
				SELECT CASE WHEN OriginalURL = '' THEN 'empty' WHEN OriginalURL LIKE 'https://%' THEN 'https' WHEN OriginalURL LIKE 'http://%' THEN 'http' ELSE 'other' END AS proto,
					CASE WHEN OriginalURL LIKE '%?%' THEN 1 ELSE 0 END AS has_query,
					CHAR_LENGTH(OriginalURL) AS url_len
				FROM hits
			) t
			GROUP BY proto, has_query
			ORDER BY proto, has_query`,
			want: func(t *testing.T, orig, flat *SelectStmt) {
				if flat.From.Subquery != nil || flat.From.Name != "hits" || flat.HasExtended {
					t.Fatalf("expected q083 to flatten to native hits query, got from=%+v hasExt=%v", flat.From, flat.HasExtended)
				}
			},
		},
	}

	for _, tc := range positive {
		t.Run(tc.name, func(t *testing.T) {
			orig := parseSingleSelectForFlattenTest(t, tc.sql)
			flat := flattenSelectDerivedTables(orig)
			if flat == orig {
				t.Fatalf("expected flattening to rewrite query")
			}
			tc.want(t, orig, flat)
		})
	}

	negative := []struct {
		name string
		sql  string
	}{
		{"group_by", `SELECT k, c FROM (SELECT k, COUNT(*) AS c FROM hits GROUP BY k) t`},
		{"having", `SELECT k FROM (SELECT k FROM hits HAVING COUNT(*) > 1) t`},
		{"distinct", `SELECT k FROM (SELECT DISTINCT k FROM hits) t`},
		{"limit", `SELECT k FROM (SELECT k FROM hits LIMIT 10) t`},
		{"offset", `SELECT k FROM (SELECT k FROM hits OFFSET 5) t`},
		{"order_by", `SELECT k FROM (SELECT k FROM hits ORDER BY k) t`},
		{"window_inner", `SELECT k, rn FROM (SELECT k, ROW_NUMBER() OVER (ORDER BY k) AS rn FROM hits) t`},
		{"aggregate_inner", `SELECT c FROM (SELECT COUNT(*) AS c FROM hits) t`},
		{"volatile_inner_select", `SELECT r FROM (SELECT RANDOM() AS r FROM hits) t`},
		{"volatile_inner_where", `SELECT k FROM (SELECT k FROM hits WHERE RANDOM() < 0.5) t`},
		{"join_inner", `SELECT a FROM (SELECT h1.a FROM hits h1 JOIN hits h2 ON h1.id = h2.id) t`},
		{"union_inner", `SELECT a FROM (SELECT a FROM hits UNION ALL SELECT a FROM hits) t`},
		{"cte_inner", `SELECT a FROM (WITH c AS (SELECT a FROM hits) SELECT a FROM c) t`},
		{"outer_join", `SELECT t.a FROM (SELECT a FROM hits) t JOIN other o ON t.a = o.a`},
		{"outer_subquery", `SELECT t.a FROM (SELECT a FROM hits) t WHERE EXISTS (SELECT 1 FROM other o WHERE o.a = t.a)`},
		{"column_aliases", `SELECT x FROM (SELECT a FROM hits) t(x)`},
		{"select_star_outer", `SELECT * FROM (SELECT a AS x FROM hits) t`},
		{"select_star_inner", `SELECT a FROM (SELECT * FROM hits) t`},
		{"duplicate_inner_name", `SELECT a FROM (SELECT x AS a, y AS a FROM hits) t`},
		{"div_risk_with_both_where", `SELECT r FROM (SELECT 10 / x AS r FROM hits WHERE x <> 0) t WHERE r > 2`},
		{"outer_where_cast_with_inner_where", `SELECT a FROM (SELECT a, b FROM hits WHERE b > 0) t WHERE CAST(a AS BIGINT) > 0`},
		{"outer_where_func_with_inner_where", `SELECT a FROM (SELECT a, b FROM hits WHERE b > 0) t WHERE MOD(10, b) > 0`},
		{"outer_where_fallible_referenced_inner_cast", `SELECT u FROM (SELECT id, CAST(raw AS UUID) AS u FROM hits) d WHERE id = 1`},
		{"qualified_outer_implicit_label_not_flattened", `SELECT d.a FROM (SELECT a FROM hits) d`},
		{"fixed_char_cast_in_inner_select", `SELECT x FROM (SELECT CAST(s AS CHAR(3)) AS x FROM hits) d`},
		{"agg_alias_collision", `SELECT x AS a, SUM(a) FROM (SELECT a, x FROM hits) t GROUP BY x`},
		{"dropped_fallible_inner_cast", `SELECT x FROM (SELECT x, CAST('not-a-uuid' AS UUID) AS ignored FROM hits) d`},
		{"dropped_fallible_inner_cmp", `SELECT x FROM (SELECT x, (x = 'bad') AS ignored FROM hits) d`},
		{"substituted_int_literal_order_by", `SELECT x FROM (SELECT x, 2 AS k FROM hits) d ORDER BY d.k`},
		{"substituted_int_literal_group_by", `SELECT x, COUNT(*) FROM (SELECT x, 1 AS k FROM hits) d GROUP BY d.k`},
		{"substituted_order_by_alias_collision", `SELECT y AS x FROM (SELECT x, y FROM hits) d ORDER BY d.x`},
		{"substituted_order_by_alias_collision_ci", `SELECT y AS X FROM (SELECT x, y FROM hits) d ORDER BY d.x`},
		{"q004_limit_groupby_not_flattened", `SELECT t.RemoteIP, t.hit_count, t.first_day FROM (SELECT RemoteIP, COUNT(*) AS hit_count, MIN(EventDate) AS first_day FROM hits GROUP BY RemoteIP ORDER BY hit_count DESC, RemoteIP LIMIT 50) t WHERE EXISTS (SELECT 1 FROM hits h WHERE h.RemoteIP = t.RemoteIP AND h.IsRefresh = 1 AND h.EventDate > t.first_day) ORDER BY t.hit_count DESC, t.RemoteIP`},
	}

	for _, tc := range negative {
		t.Run("negative_"+tc.name, func(t *testing.T) {
			orig := parseSingleSelectForFlattenTest(t, tc.sql)
			flat := flattenSelectDerivedTables(orig)
			if flat != orig {
				t.Fatalf("expected negative case %q NOT to be flattened, got from=%+v", tc.name, flat.From)
			}
		})
	}
}

func scanAllRowsForFlattenTest(t *testing.T, db *sql.DB, q string) ([][]any, []string) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query %s: %v", q, err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatalf("columns: %v", err)
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatalf("scan: %v", err)
		}
		for i, v := range vals {
			if f, ok := v.(float64); ok && !math.IsNaN(f) {
				vals[i] = math.Round(f*1e6) / 1e6
			}
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return out, cols
}

func openFlattenTestHitsDB(t *testing.T) (*collections.CollectionManager, *sql.DB, func()) {
	t.Helper()
	mgr, cleanup := openFlattenTestManager(t)
	db := OpenDB(mgr)
	stmts := []string{
		`CREATE TABLE hits (
			EventDate TEXT,
			CounterID BIGINT,
			UserID BIGINT,
			RemoteIP BIGINT,
			IsRefresh BIGINT,
			IsOldCounter BIGINT,
			Age BIGINT,
			HistoryLength BIGINT,
			UserAgentMajor TEXT,
			UserAgentMinor TEXT,
			Referer TEXT,
			OriginalURL TEXT,
			NetMajor BIGINT,
			ResolutionWidth BIGINT
		) ENGINE = column`,
		`INSERT INTO hits VALUES
			('2013-07-02', 100, 1, 10, 0, 1, 0, 5, 'Chrome', '28', '', '', 1, 800),
			('2013-07-05', 100, 1, 10, 1, 0, 15, 10, 'Chrome', '28', 'https://a.example/x?q=1', 'https://a.example/x?q=1', 1, 1200),
			('2013-07-15', 100, 2, 10, 1, 1, 22, 15, 'Chrome', '28', 'http://b.example/', 'http://b.example/', 1, 1600),
			('2013-07-16', 100, 3, 20, 0, 0, 30, 20, 'Firefox', '22', 'ftp://c.example/p?a=b', 'ftp://c.example/p?a=b', 1, 2000),
			('2013-07-17', 100, 4, 20, 1, 0, 40, 25, 'Firefox', '22', '', 'http://d.example/p?k=v', 2, 0),
			('2013-07-18', 200, 5, 30, 0, 1, 50, 30, 'Safari', '', 'https://e.example/', 'https://e.example/', 2, 900),
			('2013-07-19', 100, 6, 30, 1, 1, 20, 40, 'Chrome', '27', 'http://f.example/?x=1', 'other://z', 2, 1500),
			('2013-07-20', 100, 7, 40, 1, 0, 33, 50, 'Safari', '6', 'https://g.example/y?z=2', '', 2, 1024),
			('2013-07-22', 200, 8, 50, 0, 0, 60, 60, 'Edge', '1', '', 'https://h.example/', 3, 1920),
			('2013-07-25', 100, 1, 10, 0, 1, 28, 12, 'Chrome', '28', 'https://i.example/k', 'http://i.example/k', 1, 800)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			_ = db.Close()
			cleanup()
			t.Fatalf("exec %s: %v", s, err)
		}
	}
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}

func TestFlattenDerivedTables_ClickBenchShapesParity(t *testing.T) {
	_, db, cleanup := openFlattenTestHitsDB(t)
	defer cleanup()

	cases := []struct {
		name      string
		derived   string
		flattened string
	}{
		{
			name: "q009",
			derived: `WITH w AS (
				SELECT week_no, UserAgentMajor, UserAgentMinor, COUNT(DISTINCT UserID) AS users
				FROM (
					SELECT CAST(FLOOR(CAST(EXTRACT(DAY FROM CAST(EventDate AS DATE)) - 1 AS DOUBLE PRECISION) / 7) AS INTEGER) + 1 AS week_no,
						UserAgentMajor, UserAgentMinor, UserID
					FROM hits
					WHERE UserAgentMinor <> ''
				) x
				GROUP BY week_no, UserAgentMajor, UserAgentMinor
			), r AS (
				SELECT week_no, UserAgentMajor, UserAgentMinor, users,
					ROW_NUMBER() OVER (PARTITION BY week_no ORDER BY users DESC, UserAgentMajor, UserAgentMinor) AS rn
				FROM w
			)
			SELECT week_no, UserAgentMajor, UserAgentMinor, users, rn
			FROM r
			WHERE rn <= 3
			ORDER BY week_no, rn`,
			flattened: `WITH w AS (
				SELECT CAST(FLOOR(CAST(EXTRACT(DAY FROM CAST(EventDate AS DATE)) - 1 AS DOUBLE PRECISION) / 7) AS INTEGER) + 1 AS week_no,
					UserAgentMajor, UserAgentMinor, COUNT(DISTINCT UserID) AS users
				FROM hits
				WHERE UserAgentMinor <> ''
				GROUP BY CAST(FLOOR(CAST(EXTRACT(DAY FROM CAST(EventDate AS DATE)) - 1 AS DOUBLE PRECISION) / 7) AS INTEGER) + 1, UserAgentMajor, UserAgentMinor
			), r AS (
				SELECT week_no, UserAgentMajor, UserAgentMinor, users,
					ROW_NUMBER() OVER (PARTITION BY week_no ORDER BY users DESC, UserAgentMajor, UserAgentMinor) AS rn
				FROM w
			)
			SELECT week_no, UserAgentMajor, UserAgentMinor, users, rn
			FROM r
			WHERE rn <= 3
			ORDER BY week_no, rn`,
		},
		{
			name: "q024",
			derived: `SELECT age_band, band_order, COUNT(*) AS hits_cnt, COUNT(DISTINCT UserID) AS users,
				SUM(CASE WHEN IsOldCounter = 1 THEN 1 ELSE 0 END) AS old_counter_hits,
				AVG(HistoryLength) AS avg_history
			FROM (
				SELECT CASE WHEN Age = 0 THEN 0 WHEN Age < 18 THEN 1 WHEN Age < 25 THEN 2 WHEN Age < 35 THEN 3 WHEN Age < 45 THEN 4 ELSE 5 END AS band_order,
					CASE WHEN Age = 0 THEN 'unknown' WHEN Age < 18 THEN 'under_18' WHEN Age < 25 THEN '18_24' WHEN Age < 35 THEN '25_34' WHEN Age < 45 THEN '35_44' ELSE '45_plus' END AS age_band,
					UserID, IsOldCounter, HistoryLength
				FROM hits
				WHERE CounterID = (SELECT CounterID FROM hits GROUP BY CounterID ORDER BY COUNT(*) DESC, CounterID LIMIT 1)
			) t
			GROUP BY band_order, age_band
			ORDER BY band_order`,
			flattened: `SELECT
				CASE WHEN Age = 0 THEN 'unknown' WHEN Age < 18 THEN 'under_18' WHEN Age < 25 THEN '18_24' WHEN Age < 35 THEN '25_34' WHEN Age < 45 THEN '35_44' ELSE '45_plus' END AS age_band,
				CASE WHEN Age = 0 THEN 0 WHEN Age < 18 THEN 1 WHEN Age < 25 THEN 2 WHEN Age < 35 THEN 3 WHEN Age < 45 THEN 4 ELSE 5 END AS band_order,
				COUNT(*) AS hits_cnt, COUNT(DISTINCT UserID) AS users,
				SUM(CASE WHEN IsOldCounter = 1 THEN 1 ELSE 0 END) AS old_counter_hits,
				AVG(HistoryLength) AS avg_history
			FROM hits
			WHERE CounterID = (SELECT CounterID FROM hits GROUP BY CounterID ORDER BY COUNT(*) DESC, CounterID LIMIT 1)
			GROUP BY
				CASE WHEN Age = 0 THEN 0 WHEN Age < 18 THEN 1 WHEN Age < 25 THEN 2 WHEN Age < 35 THEN 3 WHEN Age < 45 THEN 4 ELSE 5 END,
				CASE WHEN Age = 0 THEN 'unknown' WHEN Age < 18 THEN 'under_18' WHEN Age < 25 THEN '18_24' WHEN Age < 35 THEN '25_34' WHEN Age < 45 THEN '35_44' ELSE '45_plus' END
			ORDER BY band_order`,
		},
		{
			name: "q032",
			derived: `SELECT scheme, COUNT(*) AS hits_cnt, ROUND(AVG(ref_len), 1) AS avg_ref_len,
				SUM(has_query) AS with_query, COUNT(DISTINCT UserID) AS users
			FROM (
				SELECT CASE WHEN Referer = '' THEN 'none' WHEN Referer LIKE 'https://%' THEN 'https' WHEN Referer LIKE 'http://%' THEN 'http' ELSE 'other' END AS scheme,
					CHAR_LENGTH(Referer) AS ref_len,
					CASE WHEN Referer LIKE '%?%' THEN 1 ELSE 0 END AS has_query,
					UserID
				FROM hits
				WHERE EventDate >= '2013-07-15' AND EventDate <= '2013-07-21'
			) r
			GROUP BY scheme
			ORDER BY hits_cnt DESC, scheme`,
			flattened: `SELECT
				CASE WHEN Referer = '' THEN 'none' WHEN Referer LIKE 'https://%' THEN 'https' WHEN Referer LIKE 'http://%' THEN 'http' ELSE 'other' END AS scheme,
				COUNT(*) AS hits_cnt,
				ROUND(AVG(CHAR_LENGTH(Referer)), 1) AS avg_ref_len,
				SUM(CASE WHEN Referer LIKE '%?%' THEN 1 ELSE 0 END) AS with_query,
				COUNT(DISTINCT UserID) AS users
			FROM hits
			WHERE EventDate >= '2013-07-15' AND EventDate <= '2013-07-21'
			GROUP BY CASE WHEN Referer = '' THEN 'none' WHEN Referer LIKE 'https://%' THEN 'https' WHEN Referer LIKE 'http://%' THEN 'http' ELSE 'other' END
			ORDER BY hits_cnt DESC, scheme`,
		},
		{
			name: "q078",
			derived: `SELECT NetMajor, width_band, pv, rn
			FROM (
				SELECT NetMajor, width_band, COUNT(*) AS pv,
					ROW_NUMBER() OVER (PARTITION BY NetMajor ORDER BY COUNT(*) DESC, width_band) AS rn
				FROM (
					SELECT NetMajor,
						CASE WHEN ResolutionWidth < 1024 THEN 'a_narrow' WHEN ResolutionWidth < 1440 THEN 'b_medium' WHEN ResolutionWidth < 1920 THEN 'c_wide' ELSE 'd_ultra' END AS width_band
					FROM hits
					WHERE ResolutionWidth > 0
				) s
				GROUP BY NetMajor, width_band
			) r
			WHERE rn <= 2
			ORDER BY NetMajor, rn`,
			flattened: `SELECT NetMajor, width_band, pv, rn
			FROM (
				SELECT NetMajor,
					CASE WHEN ResolutionWidth < 1024 THEN 'a_narrow' WHEN ResolutionWidth < 1440 THEN 'b_medium' WHEN ResolutionWidth < 1920 THEN 'c_wide' ELSE 'd_ultra' END AS width_band,
					COUNT(*) AS pv,
					ROW_NUMBER() OVER (PARTITION BY NetMajor ORDER BY COUNT(*) DESC, CASE WHEN ResolutionWidth < 1024 THEN 'a_narrow' WHEN ResolutionWidth < 1440 THEN 'b_medium' WHEN ResolutionWidth < 1920 THEN 'c_wide' ELSE 'd_ultra' END) AS rn
				FROM hits
				WHERE ResolutionWidth > 0
				GROUP BY NetMajor, CASE WHEN ResolutionWidth < 1024 THEN 'a_narrow' WHEN ResolutionWidth < 1440 THEN 'b_medium' WHEN ResolutionWidth < 1920 THEN 'c_wide' ELSE 'd_ultra' END
			) r
			WHERE rn <= 2
			ORDER BY NetMajor, rn`,
		},
		{
			name: "q083",
			derived: `SELECT proto, has_query, COUNT(*) AS hits_cnt, AVG(url_len) AS avg_len, MAX(url_len) AS max_len
			FROM (
				SELECT CASE WHEN OriginalURL = '' THEN 'empty' WHEN OriginalURL LIKE 'https://%' THEN 'https' WHEN OriginalURL LIKE 'http://%' THEN 'http' ELSE 'other' END AS proto,
					CASE WHEN OriginalURL LIKE '%?%' THEN 1 ELSE 0 END AS has_query,
					CHAR_LENGTH(OriginalURL) AS url_len
				FROM hits
			) t
			GROUP BY proto, has_query
			ORDER BY proto, has_query`,
			flattened: `SELECT
				CASE WHEN OriginalURL = '' THEN 'empty' WHEN OriginalURL LIKE 'https://%' THEN 'https' WHEN OriginalURL LIKE 'http://%' THEN 'http' ELSE 'other' END AS proto,
				CASE WHEN OriginalURL LIKE '%?%' THEN 1 ELSE 0 END AS has_query,
				COUNT(*) AS hits_cnt,
				AVG(CHAR_LENGTH(OriginalURL)) AS avg_len,
				MAX(CHAR_LENGTH(OriginalURL)) AS max_len
			FROM hits
			GROUP BY
				CASE WHEN OriginalURL = '' THEN 'empty' WHEN OriginalURL LIKE 'https://%' THEN 'https' WHEN OriginalURL LIKE 'http://%' THEN 'http' ELSE 'other' END,
				CASE WHEN OriginalURL LIKE '%?%' THEN 1 ELSE 0 END
			ORDER BY proto, has_query`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotRows, gotCols := scanAllRowsForFlattenTest(t, db, tc.derived)
			wantRows, wantCols := scanAllRowsForFlattenTest(t, db, tc.flattened)
			if !reflect.DeepEqual(gotCols, wantCols) {
				t.Fatalf("columns mismatch: got=%v want=%v", gotCols, wantCols)
			}
			if !reflect.DeepEqual(gotRows, wantRows) {
				t.Fatalf("rows mismatch:\ngot =%v\nwant=%v", gotRows, wantRows)
			}
			if len(gotRows) == 0 {
				t.Fatalf("expected non-empty result for %s", tc.name)
			}
		})
	}
}

func TestFlattenDerivedTables_AliasSwapShadowingAndOuterWhere(t *testing.T) {
	_, db, cleanup := openTestManagerDB(t)
	defer cleanup()

	if _, err := db.Exec(`CREATE TABLE sw (id BIGINT, a BIGINT, b BIGINT, d BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sw VALUES (1, 10, 100, 0), (2, 20, 50, 2), (3, 30, 300, 5), (4, 40, NULL, 10)`); err != nil {
		t.Fatal(err)
	}

	// Simultaneous substitution on column swap (a AS b, b AS a) must not capture.
	rows, cols := scanAllRowsForFlattenTest(t, db, `SELECT a, b FROM (SELECT a AS b, b AS a FROM sw) t WHERE a >= 100 ORDER BY b`)
	if !reflect.DeepEqual(cols, []string{"a", "b"}) {
		t.Fatalf("swap cols got=%v", cols)
	}
	wantSwap := [][]any{{int64(100), int64(10)}, {int64(300), int64(30)}}
	if !reflect.DeepEqual(rows, wantSwap) {
		t.Fatalf("swap rows got=%v want=%v", rows, wantSwap)
	}

	// Outer ORDER BY bare alias must bind to outer SELECT alias (a + 1 AS a), not inner a.
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT id, -a AS a FROM (SELECT id, a FROM sw) t ORDER BY a`)
	wantOrder := [][]any{{int64(4), int64(-40)}, {int64(3), int64(-30)}, {int64(2), int64(-20)}, {int64(1), int64(-10)}}
	if !reflect.DeepEqual(rows, wantOrder) {
		t.Fatalf("alias order got=%v want=%v", rows, wantOrder)
	}

	// Safe division-by-zero when both inner.Where and outer.Where exist (declined from flattening).
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT r FROM (SELECT 10 / d AS r FROM sw WHERE d <> 0) t WHERE r >= 2 ORDER BY r`)
	wantDiv := [][]any{{float64(2)}, {float64(5)}}
	if !reflect.DeepEqual(rows, wantDiv) {
		t.Fatalf("div guard got=%#v want=%#v", rows, wantDiv)
	}

	// NULL preservation through CAST and CASE inside flattened derived table.
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT tag, v FROM (SELECT CASE WHEN b IS NULL THEN 'missing' ELSE 'ok' END AS tag, CAST(b AS DOUBLE PRECISION) AS v FROM sw) t ORDER BY tag, v`)
	if len(rows) != 4 || rows[0][0] != "missing" || rows[0][1] != nil {
		t.Fatalf("null preservation got=%v", rows)
	}

	// Inner alias shadowing outer column name in WHERE.
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT a FROM (SELECT a + 1 AS a FROM sw WHERE a >= 20) t WHERE a > 21 ORDER BY a`)
	wantShadow := [][]any{{int64(31)}, {int64(41)}}
	if !reflect.DeepEqual(rows, wantShadow) {
		t.Fatalf("shadow where got=%v want=%v", rows, wantShadow)
	}

	// Complete unaliased projection label preservation (both directions).
	_, cols = scanAllRowsForFlattenTest(t, db, `SELECT t.a FROM (SELECT a FROM sw) t ORDER BY t.a`)
	if !reflect.DeepEqual(cols, []string{"t.a"}) {
		t.Fatalf("qualified outer label got=%v want=[t.a]", cols)
	}
	_, cols = scanAllRowsForFlattenTest(t, db, `SELECT a FROM (SELECT t2.a FROM sw t2) t ORDER BY a`)
	if !reflect.DeepEqual(cols, []string{"a"}) {
		t.Fatalf("unqualified outer over qualified inner label got=%v want=[a]", cols)
	}

	// Substituted integer literal in ORDER BY must NOT be reinterpreted as positional ordinal.
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT b, a FROM (SELECT a, b, 2 AS k FROM sw WHERE b IS NOT NULL) d ORDER BY d.k, b`)
	wantIntLitOrder := [][]any{{int64(50), int64(20)}, {int64(100), int64(10)}, {int64(300), int64(30)}}
	if !reflect.DeepEqual(rows, wantIntLitOrder) {
		t.Fatalf("int literal order by got=%v want=%v", rows, wantIntLitOrder)
	}

	// Substituted ORDER BY column must NOT bind to colliding outer SELECT alias.
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT -a AS a, id FROM (SELECT a, id FROM sw) d ORDER BY d.a`)
	wantOrderAlias := [][]any{{int64(-10), int64(1)}, {int64(-20), int64(2)}, {int64(-30), int64(3)}, {int64(-40), int64(4)}}
	if !reflect.DeepEqual(rows, wantOrderAlias) {
		t.Fatalf("order by alias collision got=%v want=%v", rows, wantOrderAlias)
	}

	// Dropped fallible inner projection must still fail compilation/execution.
	if _, err := db.Query(`SELECT a FROM (SELECT a, CAST('not-a-uuid' AS UUID) AS ignored FROM sw) d`); err == nil {
		t.Fatalf("expected error from dropped fallible UUID cast in inner derived table")
	}

	// Nested qualified derived projections must preserve normal shortening through CTE/derived boundaries.
	rows, cols = scanAllRowsForFlattenTest(t, db, `WITH c AS (SELECT d.a FROM (SELECT a FROM sw) d) SELECT a FROM c ORDER BY a`)
	if !reflect.DeepEqual(cols, []string{"a"}) || len(rows) != 4 {
		t.Fatalf("nested CTE qualified projection got cols=%v rows=%v", cols, rows)
	}
	rows, cols = scanAllRowsForFlattenTest(t, db, `SELECT q.id FROM (SELECT d.id FROM (SELECT id FROM sw) d) q ORDER BY q.id`)
	if !reflect.DeepEqual(cols, []string{"q.id"}) || len(rows) != 4 {
		t.Fatalf("nested derived qualified projection got cols=%v rows=%v", cols, rows)
	}
	// Synthesized alias must not collide with an explicit outer alias.
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT -a AS a, a FROM (SELECT t2.a FROM sw t2) d ORDER BY a`)
	wantAliasCol := [][]any{{int64(-40), int64(40)}, {int64(-30), int64(30)}, {int64(-20), int64(20)}, {int64(-10), int64(10)}}
	if !reflect.DeepEqual(rows, wantAliasCol) {
		t.Fatalf("synthesized alias collision got=%v want=%v", rows, wantAliasCol)
	}
	// Quoted dotted name derived from qualified inner expr must keep full name in CTE.
	rows, cols = scanAllRowsForFlattenTest(t, db, `WITH c AS (SELECT "t2.a" FROM (SELECT t2.a AS "t2.a" FROM sw t2) d) SELECT "t2.a" FROM c ORDER BY "t2.a"`)
	if !reflect.DeepEqual(cols, []string{"t2.a"}) || len(rows) != 4 {
		t.Fatalf("quoted dotted inner projection got cols=%v rows=%v", cols, rows)
	}

	// Referenced fallible inner projection must still fail when outer WHERE would filter out bad row.
	if _, err := db.Exec(`CREATE TABLE sw_uuid (id BIGINT, raw TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sw_uuid VALUES (1, '11111111-1111-1111-1111-111111111111'), (2, 'not-a-uuid')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Query(`SELECT u FROM (SELECT id, CAST(raw AS UUID) AS u FROM sw_uuid) d WHERE id = 1`); err == nil {
		t.Fatalf("expected error from invalid UUID on filtered row in inner derived projection")
	}

	// Implicit output label ABS(n) -> "abs" must NOT shadow inner column sort_key AS abs in ORDER BY.
	if _, err := db.Exec(`CREATE TABLE sw_abs (n BIGINT, sort_key BIGINT, abs BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sw_abs VALUES (-1, 30, 1), (-2, 10, 2), (-3, 20, 3)`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT ABS(n) FROM (SELECT n, sort_key AS abs FROM sw_abs) d ORDER BY abs`)
	wantAbsOrder := [][]any{{int64(2)}, {int64(3)}, {int64(1)}}
	if !reflect.DeepEqual(rows, wantAbsOrder) {
		t.Fatalf("implicit label ORDER BY got=%v want=%v", rows, wantAbsOrder)
	}

	// Fixed-width CHAR cast inside derived projection must keep materialized padding comparison semantics.
	if _, err := db.Exec(`CREATE TABLE sw_char (s TEXT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sw_char VALUES ('a')`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT x = CAST('a' AS CHAR(2)) FROM (SELECT CAST(s AS CHAR(3)) AS x FROM sw_char) d`)
	if !reflect.DeepEqual(rows, [][]any{{false}}) {
		t.Fatalf("derived CHAR(3) vs CHAR(2) got=%v want=[[false]]", rows)
	}

	// Outer WHERE CAST with inner WHERE filtering NULL/bad rows must not error.
	if _, err := db.Exec(`CREATE TABLE sw_cast (a TEXT, b BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sw_cast VALUES ('bad', NULL), ('2', 1)`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT a FROM (SELECT a, b FROM sw_cast WHERE b > 0) t WHERE CAST(a AS BIGINT) > 0`)
	if !reflect.DeepEqual(rows, [][]any{{"2"}}) {
		t.Fatalf("outer where cast with inner where got=%v want=[[2]]", rows)
	}

	// Nested x + x AS x clone budget must cap AST growth and leave inner boundary intact.
	qNested := `SELECT a AS x FROM sw`
	for lvl := 0; lvl < 16; lvl++ {
		qNested = fmt.Sprintf(`SELECT x + x AS x FROM (%s) t%d`, qNested, lvl)
	}
	origNested := parseSingleSelectForFlattenTest(t, qNested)
	flatNested := flattenSelectDerivedTables(origNested)
	if flatNested.From.Subquery == nil {
		t.Fatalf("expected 16-level x+x expansion to stop at clone budget and leave a derived boundary")
	}
}

func openTestManagerDB(t *testing.T) (*collections.CollectionManager, *sql.DB, func()) {
	t.Helper()
	mgr, cleanup := openFlattenTestManager(t)
	db := OpenDB(mgr)
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}

func TestCorrelatedExists_NonEqualityOperatorsAndNulls(t *testing.T) {
	_, db, cleanup := openFlattenTestHitsDB(t)
	defer cleanup()

	// q004 exact shape (derived table with GROUP BY/ORDER BY/LIMIT + correlated EXISTS with >).
	gotQ004, cols := scanAllRowsForFlattenTest(t, db, `
		SELECT t.RemoteIP, t.hit_count, t.first_day
		FROM (
			SELECT RemoteIP, COUNT(*) AS hit_count, MIN(EventDate) AS first_day
			FROM hits
			GROUP BY RemoteIP
			ORDER BY hit_count DESC, RemoteIP
			LIMIT 50
		) t
		WHERE EXISTS (
			SELECT 1 FROM hits h
			WHERE h.RemoteIP = t.RemoteIP
				AND h.IsRefresh = 1
				AND h.EventDate > t.first_day
		)
		ORDER BY t.hit_count DESC, t.RemoteIP
	`)
	if !reflect.DeepEqual(cols, []string{"t.RemoteIP", "t.hit_count", "t.first_day"}) &&
		!reflect.DeepEqual(cols, []string{"RemoteIP", "hit_count", "first_day"}) {
		t.Fatalf("q004 cols got=%v", cols)
	}
	// RemoteIP 10: hits 07-02,07-05(R),07-15(R),07-25 -> first=07-02, refresh>first YES (4)
	// RemoteIP 20: hits 07-16,07-17(R) -> first=07-16, refresh>first YES (2)
	// RemoteIP 30: hits 07-18,07-19(R) -> first=07-18, refresh>first YES (2)
	// RemoteIP 40: hits 07-20(R) -> first=07-20, refresh>first NO
	// RemoteIP 50: hits 07-22 -> no refresh NO
	wantQ004 := [][]any{
		{int64(10), int64(4), "2013-07-02"},
		{int64(20), int64(2), "2013-07-16"},
		{int64(30), int64(2), "2013-07-18"},
	}
	if !reflect.DeepEqual(gotQ004, wantQ004) {
		t.Fatalf("q004 rows got=%v want=%v", gotQ004, wantQ004)
	}

	// Comprehensive operator & NULL matrix across >, >=, <, <=, !=, NOT EXISTS,
	// flipped operands, and multi-comparison predicates.
	if _, err := db.Exec(`CREATE TABLE ex_o (id BIGINT, k BIGINT, v BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE ex_i (k BIGINT, v BIGINT, w BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_o VALUES
		(1, 1, 10),
		(2, 1, 20),
		(3, 1, 30),
		(4, 2, 10),
		(5, 3, 10),
		(6, NULL, 10),
		(7, 1, NULL),
		(8, 4, 10),
		(9, 5, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_i VALUES
		(1, 10, 100),
		(1, 20, 200),
		(1, NULL, 300),
		(2, 10, 100),
		(3, NULL, 100),
		(NULL, 99, 999),
		(4, 5, 50),
		(4, 15, 150)`); err != nil {
		t.Fatal(err)
	}

	opCases := []struct {
		name string
		sql  string
		want []int64
	}{
		{"gt", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v > o.v) ORDER BY o.id`, []int64{1, 8}},
		{"gte", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v >= o.v) ORDER BY o.id`, []int64{1, 2, 4, 8}},
		{"lt", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v < o.v) ORDER BY o.id`, []int64{2, 3, 8}},
		{"lte", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v <= o.v) ORDER BY o.id`, []int64{1, 2, 3, 4, 8}},
		{"neq", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v <> o.v) ORDER BY o.id`, []int64{1, 2, 3, 8}},
		{"flipped_lt", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE o.k = i.k AND o.v < i.v) ORDER BY o.id`, []int64{1, 8}},
		{"flipped_gte", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE o.k = i.k AND o.v >= i.v) ORDER BY o.id`, []int64{1, 2, 3, 4, 8}},
		{"not_exists_gt", `SELECT o.id FROM ex_o o WHERE NOT EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v > o.v) ORDER BY o.id`, []int64{2, 3, 4, 5, 6, 7, 9}},
		{"not_exists_neq", `SELECT o.id FROM ex_o o WHERE NOT EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v <> o.v) ORDER BY o.id`, []int64{4, 5, 6, 7, 9}},
		{"multi_cmp_range", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v > o.v AND i.w >= 150) ORDER BY o.id`, []int64{1, 8}},
		{"two_correlated_cmps", `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v >= o.v AND i.w > o.v * 15) ORDER BY o.id`, []int64{1}},
		{"two_correlated_cmps_not_exists", `SELECT o.id FROM ex_o o WHERE NOT EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v >= o.v AND i.w > o.v * 15) ORDER BY o.id`, []int64{2, 3, 4, 5, 6, 7, 8, 9}},
	}

	for _, tc := range opCases {
		t.Run(tc.name, func(t *testing.T) {
			rows, _ := scanAllRowsForFlattenTest(t, db, tc.sql)
			got := make([]int64, len(rows))
			for i, r := range rows {
				got[i] = r[0].(int64)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%s: got=%v want=%v", tc.name, got, tc.want)
			}
		})
	}

	// Standalone non-equality without any equality key must still fail closed.
	if _, err := db.Query(`SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.v > o.v)`); !errors.Is(err, ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL without equality key, got %v", err)
	}

	// Context cancellation propagates cleanly.
	ctxCancel, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.QueryContext(ctxCancel, `SELECT o.id FROM ex_o o WHERE EXISTS (SELECT 1 FROM ex_i i WHERE i.k = o.k AND i.v > o.v)`); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Tight memory budget fails closed with ErrMemoryLimitExceeded.
	_, _, cleanupMB := openTestManagerWithRows(t)
	defer cleanupMB()
}

func TestCorrelatedExists_Round2Regressions(t *testing.T) {
	_, db, cleanup := openTestManagerDB(t)
	defer cleanup()

	// 1. Canonical key: two inequality EXISTS aggregates sharing equality keys
	//    must NOT deduplicate to the same aggregate result.
	if _, err := db.Exec(`CREATE TABLE ex_ck_o (k BIGINT, v BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE ex_ck_i (k BIGINT, v BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_ck_o VALUES (1, 5), (1, 20), (2, 10)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_ck_i VALUES (1, 10), (2, 15)`); err != nil {
		t.Fatal(err)
	}
	rows, _ := scanAllRowsForFlattenTest(t, db, `
		SELECT o.k,
			SUM(CASE WHEN EXISTS (SELECT 1 FROM ex_ck_i i WHERE i.k = o.k AND i.v > o.v) THEN 1 ELSE 0 END) AS gt_cnt,
			SUM(CASE WHEN EXISTS (SELECT 1 FROM ex_ck_i i WHERE i.k = o.k AND i.v < o.v) THEN 1 ELSE 0 END) AS lt_cnt
		FROM ex_ck_o o
		GROUP BY o.k
		ORDER BY o.k
	`)
	wantCK := [][]any{
		{int64(1), int64(1), int64(1)},
		{int64(2), int64(1), int64(0)},
	}
	if !reflect.DeepEqual(rows, wantCK) {
		t.Fatalf("canonical key grouped EXISTS got=%v want=%v", rows, wantCK)
	}

	// 2. Fixed-width CHAR(N) trailing-space padding semantics:
	//    CAST('a' AS CHAR(2)) <> CAST('a' AS CHAR(3)) must be FALSE.
	if _, err := db.Exec(`CREATE TABLE ex_fc_o (id BIGINT, k BIGINT, s TEXT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE ex_fc_i (k BIGINT, s TEXT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_fc_o VALUES (1, 1, 'a'), (2, 2, 'a'), (3, 3, NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_fc_i VALUES (1, 'a'), (2, 'b'), (3, 'a')`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `
		SELECT o.id FROM ex_fc_o o
		WHERE EXISTS (SELECT 1 FROM ex_fc_i i WHERE i.k = o.k AND CAST(i.s AS CHAR(2)) <> CAST(o.s AS CHAR(3)))
		ORDER BY o.id
	`)
	wantFC := [][]any{{int64(2)}}
	if !reflect.DeepEqual(rows, wantFC) {
		t.Fatalf("fixed-width CHAR EXISTS got=%v want=%v", rows, wantFC)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `
		SELECT o.id FROM ex_fc_o o
		WHERE NOT EXISTS (SELECT 1 FROM ex_fc_i i WHERE i.k = o.k AND CAST(i.s AS CHAR(2)) <> CAST(o.s AS CHAR(3)))
		ORDER BY o.id
	`)
	wantFCNot := [][]any{{int64(1)}, {int64(3)}}
	if !reflect.DeepEqual(rows, wantFCNot) {
		t.Fatalf("fixed-width CHAR NOT EXISTS got=%v want=%v", rows, wantFCNot)
	}

	// 3. Inner UUID key with non-UUID invalid TEXT outer key must return 0 rows (not 22P02).
	if _, err := db.Exec(`CREATE TABLE ex_uuid_o (id BIGINT, k TEXT, v BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE ex_uuid_i (k UUID, v BIGINT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_uuid_o VALUES (1, 'invalid', 1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_uuid_i VALUES ('11111111-1111-1111-1111-111111111111', 2)`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `
		SELECT o.id FROM ex_uuid_o o
		WHERE EXISTS (SELECT 1 FROM ex_uuid_i i WHERE i.k = o.k AND i.v > o.v)
	`)
	if len(rows) != 0 {
		t.Fatalf("inner UUID key with invalid text outer key got=%v want empty", rows)
	}

	// 4. Local sub.With CTE shadowing a non-UUID table with a UUID column must not trigger 22P02.
	if _, err := db.Exec(`CREATE TABLE ex_shadow_base (k TEXT, v BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `
		SELECT o.id FROM ex_uuid_o o
		WHERE EXISTS (
			WITH ex_shadow_base AS (SELECT k, v FROM ex_uuid_i)
			SELECT 1 FROM ex_shadow_base i WHERE i.k = o.k AND i.v > o.v
		)
	`)
	if len(rows) != 0 {
		t.Fatalf("shadowed local UUID CTE with invalid text outer key got=%v want empty", rows)
	}

	// 5. buildOuterSemiJoinFilter must not break fixed-width CHAR equality keys.
	rows, _ = scanAllRowsForFlattenTest(t, db, `
		SELECT o.id FROM ex_fc_o o
		WHERE EXISTS (SELECT 1 FROM ex_fc_i i WHERE CAST(i.s AS CHAR(3)) = CAST(o.s AS CHAR(2)) AND i.k >= o.k)
		ORDER BY o.id
	`)
	if !reflect.DeepEqual(rows, [][]any{{int64(1)}, {int64(2)}}) {
		t.Fatalf("fixed-width CHAR eq-key EXISTS got=%v want=[[1] [2]]", rows)
	}

	// 6. CmpOuterExprs traversal (exprReferencesIDOrDoc / containsNonWindowAggregate).
	cmpAggExpr := &resolvedExistsExpr{
		OuterExprs:    []Expr{&IdentExpr{Parts: []string{"k"}}},
		CmpOps:        []query.BinaryOp{query.OpGt},
		CmpOuterExprs: []Expr{&FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"v"}}}}},
	}
	if !containsNonWindowAggregate(cmpAggExpr) {
		t.Fatalf("expected containsNonWindowAggregate to descend into CmpOuterExprs")
	}
	cmpIDExpr := &resolvedExistsExpr{
		OuterExprs:    []Expr{&IdentExpr{Parts: []string{"k"}}},
		CmpOps:        []query.BinaryOp{query.OpGt},
		CmpOuterExprs: []Expr{&IdentExpr{Parts: []string{"_id"}}},
	}
	if !exprReferencesIDOrDoc(cmpIDExpr) {
		t.Fatalf("expected exprReferencesIDOrDoc to descend into CmpOuterExprs")
	}

	// 7. Inequality EXISTS on UUID comparison operands normalizes literals and rejects malformed UUID text (22P02).
	if _, err := db.Exec(`CREATE TABLE ex_uu_o (k BIGINT, u UUID)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_uu_o VALUES (1, '550e8400-e29b-41d4-a716-446655440000')`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT o.k FROM ex_uu_o o WHERE EXISTS (SELECT 1 FROM ex_ck_i i WHERE i.k = o.k AND o.u <> '550E8400-E29B-41D4-A716-446655440000')`)
	if len(rows) != 0 {
		t.Fatalf("expected 0 rows for UUID uppercase literal inequality EXISTS, got %v", rows)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT o.k FROM ex_uu_o o WHERE EXISTS (SELECT 1 FROM ex_ck_i i WHERE i.k = o.k AND COALESCE(o.u, o.u) <> '550E8400-E29B-41D4-A716-446655440000')`)
	if len(rows) != 0 {
		t.Fatalf("expected 0 rows for wrapped COALESCE UUID inequality EXISTS, got %v", rows)
	}
	if _, err := db.Query(`SELECT o.k FROM ex_uu_o o WHERE EXISTS (SELECT 1 FROM ex_ck_i i WHERE i.k = o.k AND o.u <> 'not-a-uuid')`); err == nil {
		t.Fatalf("expected 22P02 error for malformed UUID literal inequality EXISTS")
	} else {
		var se *SQLStateError
		if !errors.As(err, &se) || se.Code != sqlStateInvalidTextRepr {
			t.Fatalf("expected SQLSTATE %s for malformed UUID literal inequality EXISTS, got %v", sqlStateInvalidTextRepr, err)
		}
	}
	// Two UUID columns compared with > must work cleanly.
	if _, err := db.Exec(`CREATE TABLE ex_uu_pair_o (k BIGINT, u UUID)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE ex_uu_pair_i (k BIGINT, u UUID)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_uu_pair_o VALUES (1, '11111111-1111-1111-1111-111111111111'), (2, 'ffffffff-ffff-ffff-ffff-ffffffffffff')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO ex_uu_pair_i VALUES (1, '22222222-2222-2222-2222-222222222222'), (2, 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa')`); err != nil {
		t.Fatal(err)
	}
	rows, _ = scanAllRowsForFlattenTest(t, db, `SELECT o.k FROM ex_uu_pair_o o WHERE EXISTS (SELECT 1 FROM ex_uu_pair_i i WHERE i.k = o.k AND i.u > o.u) ORDER BY o.k`)
	if !reflect.DeepEqual(rows, [][]any{{int64(1)}}) {
		t.Fatalf("two UUID column inequality EXISTS got=%v want=[[1]]", rows)
	}

	// 8. Volatile outer comparison operand must fail closed.
	if _, err := db.Query(`SELECT o.k FROM ex_ck_o o WHERE EXISTS (SELECT 1 FROM ex_ck_i i WHERE i.k = o.k AND i.v > o.v + RANDOM())`); !errors.Is(err, ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for volatile outer comparison operand, got %v", err)
	}
}

func openTestManagerWithRows(t *testing.T) (*collections.CollectionManager, *sql.DB, func()) {
	t.Helper()
	mgr, cleanup := openFlattenTestManager(t)
	db := OpenDB(mgr)
	if _, err := db.Exec(`CREATE TABLE mb_o (id BIGINT, k BIGINT, v BIGINT) ENGINE = column`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 100; i++ {
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO mb_o VALUES (%d, %d, %d)`, i, i, i)); err != nil {
			t.Fatal(err)
		}
	}
	tight := OpenDB(mgr, WithMaxMemoryBytes(512))
	if _, err := tight.Query(`SELECT o.id FROM mb_o o WHERE EXISTS (SELECT 1 FROM mb_o i WHERE i.k = o.k AND i.v > o.v - 1)`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		_ = tight.Close()
		_ = db.Close()
		cleanup()
		t.Fatalf("expected ErrMemoryLimitExceeded on tight budget, got %v", err)
	}
	_ = tight.Close()
	return mgr, db, func() {
		_ = db.Close()
		cleanup()
	}
}
