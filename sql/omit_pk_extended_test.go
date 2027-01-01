package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

type omitPKTestRow struct {
	WatchID         int64  `json:"watchid"`
	AdvEngineID     int64  `json:"advengineid"`
	EventDate       string `json:"eventdate"`
	EventTime       int64  `json:"eventtime"`
	RegionID        int64  `json:"regionid"`
	UserID          int64  `json:"userid"`
	ResolutionWidth int64  `json:"resolutionwidth"`
	SearchPhrase    string `json:"searchphrase"`
	URL             string `json:"url"`
	UnusedPadA      string `json:"unusedpada"`
	UnusedPadB      string `json:"unusedpadb"`
	UnusedPadC      int64  `json:"unusedpadc"`
	UnusedPadD      int64  `json:"unusedpadd"`
	ExtraUndeclared string `json:"extra_undeclared,omitempty"`
}

func setupOmitPKAndPKTables(t *testing.T, nRows int) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	dir := t.TempDir()
	mgr, db, closeFn := jsonbenchOpenDBWithCopy(t, dir, true)

	createSQL := func(table string, omitPK bool) string {
		extraOpts := ""
		if omitPK {
			extraOpts = `,
    retained_payload = 'none',
    omit_primary_key_index = true`
		}
		return fmt.Sprintf(`CREATE TABLE %s (
    watchid BIGINT NOT NULL,
    advengineid BIGINT NOT NULL,
    eventdate TEXT NOT NULL,
    eventtime BIGINT NOT NULL,
    regionid BIGINT NOT NULL,
    userid BIGINT NOT NULL,
    resolutionwidth BIGINT NOT NULL,
    searchphrase TEXT NOT NULL,
    url TEXT NOT NULL,
    unusedpada TEXT NOT NULL,
    unusedpadb TEXT NOT NULL,
    unusedpadc BIGINT NOT NULL,
    unusedpadd BIGINT NOT NULL
) ENGINE = column WITH (
    document_format = 'json'%s
) ORDER BY (eventdate, regionid, userid, eventtime)`, table, extraOpts)
	}

	if _, err := db.Exec(createSQL("hits_pk", false)); err != nil {
		closeFn()
		t.Fatalf("CREATE TABLE hits_pk: %v", err)
	}
	if _, err := db.Exec(createSQL("hits_none", true)); err != nil {
		closeFn()
		t.Fatalf("CREATE TABLE hits_none: %v", err)
	}

	ndjsonPath := filepath.Join(dir, "hits.ndjson")
	f, err := os.Create(ndjsonPath)
	if err != nil {
		closeFn()
		t.Fatalf("os.Create: %v", err)
	}
	pad := strings.Repeat("x", 64)
	enc := json.NewEncoder(f)
	for i := 0; i < nRows; i++ {
		day := 1 + (i % 15)
		adv := int64(0)
		if i%3 == 0 {
			adv = int64(1 + (i % 4))
		}
		phrase := ""
		if i%5 == 0 {
			phrase = fmt.Sprintf("term_%d", i%7)
		}
		row := omitPKTestRow{
			WatchID:         int64(1000 + i),
			AdvEngineID:     adv,
			EventDate:       fmt.Sprintf("2013-07-%02d", day),
			EventTime:       int64(1372636800 + i*10),
			RegionID:        int64(10 + (i % 6)),
			UserID:          int64(100 + (i % 12)),
			ResolutionWidth: int64(800 + (i%5)*200),
			SearchPhrase:    phrase,
			URL:             fmt.Sprintf("https://example.com/p/%d", i%20),
			UnusedPadA:      pad,
			UnusedPadB:      pad,
			UnusedPadC:      int64(i * 7),
			UnusedPadD:      int64(i * 11),
			ExtraUndeclared: "dropped_on_none",
		}
		if err := enc.Encode(row); err != nil {
			_ = f.Close()
			closeFn()
			t.Fatalf("encode row %d: %v", i, err)
		}
	}
	if err := f.Close(); err != nil {
		closeFn()
		t.Fatalf("close ndjson: %v", err)
	}

	for _, tbl := range []string{"hits_pk", "hits_none"} {
		if _, err := db.Exec(fmt.Sprintf(`COPY %s FROM '%s' (FORMAT ndjson, COMPACT true)`, tbl, ndjsonPath)); err != nil {
			closeFn()
			t.Fatalf("COPY %s: %v", tbl, err)
		}
	}
	return mgr, db, closeFn
}

func queryAllRowsNormalized(t *testing.T, db *stdsql.DB, q string) ([]string, [][]any) {
	t.Helper()
	rows, err := db.Query(q)
	if err != nil {
		t.Fatalf("query failed: %s\nerr=%v", q, err)
	}
	defer func() { _ = rows.Close() }()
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
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				vals[i] = string(b)
			}
		}
		out = append(out, vals)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	return cols, out
}

func assertSQLResultsEqual(t *testing.T, name string, wantCols []string, wantRows [][]any, gotCols []string, gotRows [][]any) {
	t.Helper()
	if !reflect.DeepEqual(wantCols, gotCols) {
		t.Fatalf("%s: columns mismatch want=%v got=%v", name, wantCols, gotCols)
	}
	if len(wantRows) != len(gotRows) {
		t.Fatalf("%s: row count mismatch want=%d got=%d\nwant=%v\ngot=%v", name, len(wantRows), len(gotRows), wantRows, gotRows)
	}
	for r := range wantRows {
		if len(wantRows[r]) != len(gotRows[r]) {
			t.Fatalf("%s row %d: width mismatch want=%v got=%v", name, r, wantRows[r], gotRows[r])
		}
		for c := range wantRows[r] {
			w, g := wantRows[r][c], gotRows[r][c]
			if wf, okW := w.(float64); okW {
				if gf, okG := g.(float64); okG {
					if math.IsNaN(wf) && math.IsNaN(gf) {
						continue
					}
					if math.Abs(wf-gf) <= 1e-9*math.Max(1, math.Abs(wf)) {
						continue
					}
				}
			}
			if !reflect.DeepEqual(w, g) {
				t.Fatalf("%s row %d col %d (%s): want=%#v got=%#v", name, r, c, wantCols[c], w, g)
			}
		}
	}
}

func TestOmitPKExtendedSQL_ParityAcrossAnalyticalShapes(t *testing.T) {
	_, db, closeFn := setupOmitPKAndPKTables(t, 120)
	defer closeFn()

	queries := []struct {
		name string
		sql  string
	}{
		{
			name: "q001_cte_rownumber_selfjoin_case_groupby",
			sql: `WITH ranked AS (
    SELECT advengineid, regionid, eventtime, resolutionwidth,
           ROW_NUMBER() OVER (PARTITION BY advengineid ORDER BY eventtime, watchid) AS rn
    FROM %s
    WHERE advengineid <> 0
)
SELECT CASE WHEN r1.resolutionwidth >= 1200 THEN 'wide' ELSE 'std' END AS bucket,
       COUNT(*) AS cnt,
       SUM(r2.regionid) AS sum_reg
FROM ranked r1
JOIN ranked r2 ON r1.advengineid = r2.advengineid AND r1.rn = r2.rn
GROUP BY CASE WHEN r1.resolutionwidth >= 1200 THEN 'wide' ELSE 'std' END
ORDER BY bucket`,
		},
		{
			name: "q007_two_ctes_rownumber_join_groupby_having",
			sql: `WITH d1 AS (
    SELECT userid, regionid, eventdate, resolutionwidth,
           ROW_NUMBER() OVER (PARTITION BY userid ORDER BY eventtime, watchid) AS rn
    FROM %s
    WHERE eventdate BETWEEN '2013-07-02' AND '2013-07-10'
),
d2 AS (
    SELECT userid, advengineid,
           ROW_NUMBER() OVER (PARTITION BY userid ORDER BY eventtime, watchid) AS rn
    FROM %s
    WHERE eventdate BETWEEN '2013-07-02' AND '2013-07-10'
)
SELECT d1.regionid, COUNT(*) AS cnt, AVG(d1.resolutionwidth) AS avg_w
FROM d1
JOIN d2 ON d1.userid = d2.userid AND d1.rn = d2.rn
GROUP BY d1.regionid
HAVING COUNT(*) >= 2
ORDER BY d1.regionid`,
		},
		{
			name: "q054_uncorrelated_scalar_avg_in_case_select",
			sql: `SELECT regionid,
       AVG(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM %s) THEN 1.0 ELSE 0.0 END) AS above_avg_rate
FROM %s
GROUP BY regionid
ORDER BY regionid`,
		},
		{
			name: "q084_uncorrelated_scalar_count_in_select",
			sql: `SELECT advengineid,
       COUNT(*) * 1.0 / (SELECT COUNT(*) FROM %s) AS share
FROM %s
GROUP BY advengineid
ORDER BY advengineid`,
		},
		{
			name: "q093_uncorrelated_scalar_subquery_in_having",
			sql: `SELECT regionid, COUNT(*) AS c
FROM %s
GROUP BY regionid
HAVING COUNT(*) >= (SELECT AVG(cnt) FROM (SELECT COUNT(*) AS cnt FROM %s GROUP BY regionid) t)
ORDER BY regionid`,
		},
		{
			name: "q079_join_hits_with_derived_table",
			sql: `SELECT h.regionid, COUNT(*) AS cnt, SUM(v.avg_w) AS sum_avg_w
FROM %s h
JOIN (
    SELECT userid, AVG(resolutionwidth) AS avg_w
    FROM %s
    WHERE advengineid <> 0
    GROUP BY userid
) v ON h.userid = v.userid
GROUP BY h.regionid
ORDER BY h.regionid`,
		},
		{
			name: "q100_join_hits_with_small_cte",
			sql: `WITH small_v AS (
    SELECT DISTINCT userid
    FROM %s
    WHERE searchphrase <> ''
    LIMIT 4
)
SELECT h.regionid, COUNT(*) AS cnt
FROM %s h
JOIN small_v v ON h.userid = v.userid
GROUP BY h.regionid
ORDER BY h.regionid`,
		},
		{
			name: "q100_join_hits_with_empty_cte",
			sql: `WITH empty_v AS (
    SELECT userid FROM %s WHERE advengineid = -9999
)
SELECT h.regionid, COUNT(*) AS cnt
FROM %s h
JOIN empty_v v ON h.userid = v.userid
GROUP BY h.regionid
ORDER BY h.regionid`,
		},
		{
			name: "q100_join_hits_with_all_null_key_cte",
			sql: `WITH null_v AS (
    SELECT NULL AS userid
)
SELECT h.regionid, COUNT(*) AS cnt
FROM %s h
JOIN null_v v ON h.userid = v.userid
GROUP BY h.regionid
ORDER BY h.regionid`,
		},
		{
			name: "q100_join_hits_with_string_small_cte",
			sql: `WITH phrases AS (
    SELECT DISTINCT searchphrase
    FROM %s
    WHERE searchphrase <> ''
    ORDER BY searchphrase
    LIMIT 3
)
SELECT h.searchphrase, COUNT(*) AS cnt
FROM %s h
JOIN phrases p ON h.searchphrase = p.searchphrase
GROUP BY h.searchphrase
ORDER BY h.searchphrase`,
		},
		{
			name: "q031_correlated_scalar_agg_subquery_in_where",
			sql: `SELECT h.regionid, COUNT(*) AS cnt
FROM %s h
WHERE h.resolutionwidth > (SELECT AVG(h2.resolutionwidth) FROM %s h2 WHERE h2.regionid = h.regionid)
GROUP BY h.regionid
ORDER BY h.regionid`,
		},
		{
			name: "window_no_cte",
			sql: `SELECT watchid, regionid,
       ROW_NUMBER() OVER (PARTITION BY regionid ORDER BY eventtime, watchid) AS rn
FROM %s
WHERE regionid = 10
ORDER BY watchid
LIMIT 10`,
		},
		{
			name: "select_scalar_subquery_empty_returns_null",
			sql: `SELECT regionid,
       (SELECT MAX(resolutionwidth) FROM %s WHERE advengineid = -9999) AS empty_max
FROM %s
GROUP BY regionid
ORDER BY regionid`,
		},
		{
			name: "select_scalar_subquery_zero_outer_rows_no_error",
			sql: `SELECT regionid,
       (SELECT 1 / 0) AS boom
FROM %s
WHERE advengineid = -9999`,
		},
		{
			name: "non_extended_select_star_parity",
			sql:  `SELECT * FROM %s ORDER BY watchid LIMIT 5`,
		},
		{
			name: "combined_where_select_having_uncorrelated_subqueries",
			sql: `SELECT regionid,
       AVG(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM %s) THEN 1.0 ELSE 0.0 END) AS rate
FROM %s
WHERE advengineid IN (SELECT DISTINCT advengineid FROM %s WHERE advengineid <> 0)
GROUP BY regionid
HAVING COUNT(*) >= (SELECT MIN(cnt) FROM (SELECT COUNT(*) AS cnt FROM %s WHERE advengineid <> 0 GROUP BY regionid) t)
ORDER BY regionid`,
		},
		{
			name: "having_with_select_alias_and_scalar_subquery",
			sql: `SELECT regionid, COUNT(*) AS c
FROM %s
GROUP BY regionid
HAVING c >= (SELECT AVG(cnt) FROM (SELECT COUNT(*) AS cnt FROM %s GROUP BY regionid) t)
ORDER BY regionid`,
		},
		{
			name: "join_with_where_and_small_cte",
			sql: `WITH small_v AS (
    SELECT DISTINCT userid FROM %s WHERE regionid IN (10, 11)
)
SELECT h.regionid, COUNT(*) AS cnt
FROM %s h
JOIN small_v v ON h.userid = v.userid
WHERE h.advengineid <> 0 AND h.eventdate BETWEEN '2013-07-01' AND '2013-07-10'
GROUP BY h.regionid
ORDER BY h.regionid`,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			nFmt := strings.Count(tc.sql, "%s")
			pkArgs := make([]any, nFmt)
			noneArgs := make([]any, nFmt)
			for i := 0; i < nFmt; i++ {
				pkArgs[i] = "hits_pk"
				noneArgs[i] = "hits_none"
			}
			pkSQL := fmt.Sprintf(tc.sql, pkArgs...)
			noneSQL := fmt.Sprintf(tc.sql, noneArgs...)

			wantCols, wantRows := queryAllRowsNormalized(t, db, pkSQL)
			gotCols, gotRows := queryAllRowsNormalized(t, db, noneSQL)
			assertSQLResultsEqual(t, tc.name, wantCols, wantRows, gotCols, gotRows)
		})
	}
}

func TestOmitPKExtendedSQL_MultiRowScalarSubqueryErrorsAndFailClosed(t *testing.T) {
	_, db, closeFn := setupOmitPKAndPKTables(t, 20)
	defer closeFn()

	// Non-empty outer query with multi-row scalar subquery in SELECT must return cardinality error.
	rows, err := db.Query(`SELECT regionid, (SELECT userid FROM hits_none) FROM hits_none LIMIT 1`)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		_ = rows.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "more than one row") {
		t.Fatalf("expected \"more than one row\" cardinality error, got %v", err)
	}

	// Regression: qualified/SELECT undeclared JSON fields matching an output alias
	// must NOT be exempted from requiring _doc on retained PK-indexed tables.
	for _, q := range []string{
		`SELECT extra_undeclared FROM hits_pk LIMIT 1`,
		`SELECT extra_undeclared, ROW_NUMBER() OVER () FROM hits_pk LIMIT 1`,
		`SELECT extra_undeclared AS extra_undeclared, ROW_NUMBER() OVER () FROM hits_pk LIMIT 1`,
		`SELECT h.extra_undeclared AS extra_undeclared, ROW_NUMBER() OVER () FROM hits_pk h LIMIT 1`,
	} {
		var val stdsql.NullString
		var rn int64
		if strings.Contains(q, "ROW_NUMBER") {
			if err := db.QueryRow(q).Scan(&val, &rn); err != nil {
				t.Errorf("%s: %v", q, err)
				continue
			}
			if !val.Valid || val.String != "dropped_on_none" || rn != 1 {
				t.Errorf("%s: got (%v, %d), want (\"dropped_on_none\", 1)", q, val, rn)
			}
		} else {
			if err := db.QueryRow(q).Scan(&val); err != nil {
				t.Errorf("%s: %v", q, err)
				continue
			}
			if !val.Valid || val.String != "dropped_on_none" {
				t.Errorf("%s: got %v, want \"dropped_on_none\"", q, val)
			}
		}
	}

	// Negative fail-closed tests: any reference to _id, _doc, *, undeclared JSON
	// field, or root JSON extract on omit_primary_key_index=true, retained_payload='none'
	// MUST return ErrPrimaryKeyIndexOmitted.
	failClosed := []struct {
		name string
		sql  string
	}{
		{"select_id", `SELECT _id FROM hits_none LIMIT 1`},
		{"select_doc", `SELECT _doc FROM hits_none LIMIT 1`},
		{"cte_select_star_conservative", `WITH c AS (SELECT * FROM hits_none) SELECT regionid FROM c LIMIT 1`},
		{"cte_select_id", `WITH c AS (SELECT _id, regionid FROM hits_none) SELECT regionid FROM c LIMIT 1`},
		{"window_order_by_id", `SELECT regionid, ROW_NUMBER() OVER (ORDER BY _id) FROM hits_none`},
		{"select_undeclared_json_field", `SELECT extra_undeclared FROM hits_none LIMIT 1`},
		{"select_undeclared_matching_select_alias", `SELECT extra_undeclared AS extra_undeclared, ROW_NUMBER() OVER () FROM hits_none LIMIT 1`},
		{"select_qualified_undeclared_matching_select_alias", `SELECT h.extra_undeclared AS extra_undeclared, ROW_NUMBER() OVER () FROM hits_none h LIMIT 1`},
		{"where_undeclared_matching_select_alias", `SELECT regionid AS extra_undeclared FROM hits_none WHERE extra_undeclared = 1`},
		{"root_json_arrow", `SELECT h->'extra_undeclared' FROM hits_none h LIMIT 1`},
		{"join_empty_cte_select_id", `WITH empty_v AS (SELECT userid FROM hits_none WHERE advengineid = -9999) SELECT h._id FROM hits_none h JOIN empty_v v ON h.userid = v.userid`},
		{"subquery_select_id_on_outer", `SELECT h.regionid FROM hits_none h WHERE EXISTS (SELECT 1 FROM hits_none h2 WHERE h2.regionid = h.regionid AND h._id = 'x')`},
		{"select_scalar_subquery_referencing_id", `SELECT regionid, (SELECT MAX(_id) FROM hits_none) FROM hits_none GROUP BY regionid`},
	}

	for _, tc := range failClosed {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.sql)
			if err == nil {
				for rows.Next() {
				}
				err = rows.Err()
				_ = rows.Close()
			}
			if !errors.Is(err, collections.ErrPrimaryKeyIndexOmitted) {
				t.Fatalf("%s: err=%v want errors.Is(_, ErrPrimaryKeyIndexOmitted)", tc.name, err)
			}
		})
	}
}

func TestOmitPKExtendedSQL_NativeDecorrelatedSelectAndHavingSkipMemTable(t *testing.T) {
	mgr, _, closeFn := setupOmitPKAndPKTables(t, 60)
	defer closeFn()

	ctx := context.Background()
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "q054_select_avg_case",
			sql:  `SELECT regionid, AVG(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM hits_none) THEN 1.0 ELSE 0.0 END) FROM hits_none GROUP BY regionid ORDER BY regionid`,
		},
		{
			name: "q084_select_count_share",
			sql:  `SELECT advengineid, COUNT(*) * 1.0 / (SELECT COUNT(*) FROM hits_none) AS share FROM hits_none GROUP BY advengineid ORDER BY advengineid`,
		},
		{
			name: "q093_having_scalar_subquery",
			sql:  `SELECT regionid, COUNT(*) AS c FROM hits_none GROUP BY regionid HAVING COUNT(*) >= (SELECT AVG(cnt) FROM (SELECT COUNT(*) AS cnt FROM hits_none GROUP BY regionid) t) ORDER BY regionid`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatalf("Conn: %v", err)
			}
			defer func() { _ = conn.Close() }()
			rows, err := conn.QueryContext(ctx, tc.sql)
			if err != nil {
				t.Fatalf("QueryContext(%s): %v", tc.name, err)
			}
			count := 0
			for rows.Next() {
				count++
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			_ = rows.Close()
			if count == 0 {
				t.Fatalf("%s returned 0 rows", tc.name)
			}
		})
	}
	_ = query.QueryOptions{}
}

func TestOmitPKExtendedSQL_ReviewRegressions(t *testing.T) {
	dir := t.TempDir()
	mgr, db, closeFn := jsonbenchOpenDBWithCopy(t, dir, true)
	defer closeFn()

	stmts := []string{
		`CREATE TABLE rr_l (id BIGINT NOT NULL, status BIGINT NOT NULL, n BIGINT NOT NULL, x BIGINT NOT NULL, arr BIGINT[]) ENGINE = row`,
		`CREATE TABLE rr_r (id BIGINT NOT NULL, status BIGINT NOT NULL, den BIGINT NOT NULL, keep BIGINT NOT NULL) ENGINE = row`,
		`INSERT INTO rr_l VALUES (1, 1, 2, 99, ARRAY[1, 2])`,
		`INSERT INTO rr_r VALUES (1, 0, 0, 0)`,
		`CREATE TABLE rr_doc (id BIGINT NOT NULL, payload TEXT) ENGINE = column WITH (document_format = 'json', retained_payload = 'non-column') ORDER BY (id)`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("setup %s: %v", s, err)
		}
	}
	docCol, err := mgr.OpenCollection("rr_doc")
	if err != nil {
		t.Fatalf("OpenCollection rr_doc: %v", err)
	}
	if _, err := docCol.Insert([]byte("d1"), []byte(`{"id":1,"payload":"ok","extra":[9,10]}`)); err != nil {
		t.Fatalf("insert rr_doc: %v", err)
	}

	// 1. Unqualified WHERE status = 1 in INNER JOIN must bind left-first (keep l.status=1, r.status=0).
	t.Run("unqualified_where_binds_left_in_join", func(t *testing.T) {
		var ls, rs int64
		var rn int64
		err := db.QueryRow(`SELECT l.status, r.status, ROW_NUMBER() OVER () FROM rr_l l JOIN rr_r r ON l.id = r.id WHERE status = 1`).Scan(&ls, &rs, &rn)
		if err != nil || ls != 1 || rs != 0 || rn != 1 {
			t.Fatalf("got (%d,%d,%d,err=%v) want (1,0,1,nil)", ls, rs, rn, err)
		}
	})

	// 2. General JOIN ON with fallible expression must NOT be skipped by WHERE pushdown.
	t.Run("join_on_fallible_error_not_suppressed", func(t *testing.T) {
		rows, err := db.Query(`SELECT l.id, ROW_NUMBER() OVER () FROM rr_l l JOIN rr_r r ON l.id = r.id AND div(1, r.den) = 1 WHERE l.status = 999`)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil {
			t.Fatalf("expected division-by-zero error from JOIN ON, got nil")
		}
	})

	// 3. UNNEST alias shadowing same-named base column must filter unnested element, not base column.
	t.Run("unnest_alias_shadows_base_column", func(t *testing.T) {
		var got int64
		var rn int64
		err := db.QueryRow(`SELECT x, ROW_NUMBER() OVER () FROM rr_l CROSS JOIN UNNEST(arr) AS x WHERE x = 1`).Scan(&got, &rn)
		if err != nil || got != 1 || rn != 1 {
			t.Fatalf("got (%d,%d,err=%v) want (1,1,nil)", got, rn, err)
		}
	})

	// 4. Unqualified UNNEST(extra) on undeclared JSON array must retain _doc.
	t.Run("unqualified_unnest_undeclared_doc_array", func(t *testing.T) {
		_, rows := queryAllRowsNormalized(t, db, `SELECT e, ROW_NUMBER() OVER (ORDER BY e) FROM rr_doc CROSS JOIN UNNEST(extra) AS e ORDER BY e`)
		if len(rows) != 2 || fmt.Sprint(rows[0][0]) != "9" || fmt.Sprint(rows[1][0]) != "10" {
			t.Fatalf("got %v want [[9 1] [10 2]]", rows)
		}
	})

	// 5. Nested LATERAL table-function args and 2nd+ VALUES row retain outer column t.n.
	t.Run("lateral_tablefunc_and_values_all_rows", func(t *testing.T) {
		_, rows1 := queryAllRowsNormalized(t, db, `SELECT u.id, s.g FROM rr_l u CROSS JOIN LATERAL (SELECT g FROM generate_series(1, u.n) AS s(g)) s ORDER BY s.g`)
		if len(rows1) != 2 {
			t.Fatalf("lateral tablefunc got %v want 2 rows", rows1)
		}
		_, rows2 := queryAllRowsNormalized(t, db, `SELECT u.id, v.x FROM rr_l u CROSS JOIN LATERAL (VALUES (0), (u.n)) AS v(x) ORDER BY v.x`)
		if len(rows2) != 2 || fmt.Sprint(rows2[0][1]) != "0" || fmt.Sprint(rows2[1][1]) != "2" {
			t.Fatalf("lateral values got %v want [[1 0] [1 2]]", rows2)
		}
	})

	// 6. Speculative scalar subquery budget failure on empty outer table must not error.
	t.Run("empty_outer_speculative_scalar_budget_deferred", func(t *testing.T) {
		_, err := db.Exec(`CREATE TABLE rr_empty (id BIGINT NOT NULL) ENGINE = row`)
		if err != nil {
			t.Fatalf("CREATE rr_empty: %v", err)
		}
		_, err = db.Exec(`CREATE TABLE rr_big (s TEXT NOT NULL) ENGINE = row`)
		if err != nil {
			t.Fatalf("CREATE rr_big: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf(`INSERT INTO rr_big VALUES ('%s')`, strings.Repeat("z", 4096))); err != nil {
			t.Fatalf("INSERT rr_big: %v", err)
		}
		tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(1<<20), tdbsql.WithMaxResultBytes(512))
		defer func() { _ = tightDB.Close() }()
		rows, err := tightDB.Query(`SELECT id, (SELECT s FROM rr_big LIMIT 1) FROM rr_empty`)
		if err != nil {
			t.Fatalf("empty outer query failed: %v", err)
		}
		count := 0
		for rows.Next() {
			count++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		_ = rows.Close()
		if count != 0 {
			t.Fatalf("expected 0 rows, got %d", count)
		}
	})

	// 7. Declared _id column must stay in narrowed projection when explicitly requested.
	t.Run("declared_id_retained_in_narrowed_projection", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_decl_id (_id TEXT PRIMARY KEY, n BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE rr_decl_id: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rr_decl_id VALUES ('pk1', 7)`); err != nil {
			t.Fatalf("INSERT rr_decl_id: %v", err)
		}
		var id string
		var rn int64
		if err := db.QueryRow(`SELECT _id, ROW_NUMBER() OVER () FROM rr_decl_id`).Scan(&id, &rn); err != nil {
			t.Fatalf("SELECT _id: %v", err)
		}
		if id != "pk1" || rn != 1 {
			t.Fatalf("got (%q, %d), want (\"pk1\", 1)", id, rn)
		}
	})

	// 8. Pre-JOIN UNNEST(extra) and JOIN ON x = r.id CROSS JOIN UNNEST(arr) AS x preserve exact semantics.
	t.Run("join_with_unnest_conservative_semantics", func(t *testing.T) {
		_, rows1 := queryAllRowsNormalized(t, db, `SELECT e, r.id FROM rr_doc CROSS JOIN UNNEST(extra) AS e JOIN rr_r r ON rr_doc.id = r.id ORDER BY e`)
		if len(rows1) != 2 || fmt.Sprint(rows1[0][0]) != "9" || fmt.Sprint(rows1[1][0]) != "10" {
			t.Fatalf("pre-JOIN UNNEST(extra) got %v want [[9 1] [10 1]]", rows1)
		}
		_, rows2 := queryAllRowsNormalized(t, db, `SELECT r.id, e FROM rr_l l JOIN rr_r r ON x = r.id CROSS JOIN UNNEST(l.arr) AS e ORDER BY e`)
		if len(rows2) != 0 {
			t.Fatalf("expected 0 rows (l.x=99 != r.id=1), got %v", rows2)
		}
		// Ensure l.x is retained for JOIN ON alongside post-JOIN UNNEST.
		if _, err := db.Exec(`INSERT INTO rr_l VALUES (2, 1, 2, 1, ARRAY[10, 20])`); err != nil {
			t.Fatalf("insert rr_l row 2: %v", err)
		}
		_, rows3 := queryAllRowsNormalized(t, db, `SELECT l.id, e FROM rr_l l JOIN rr_r r ON x = r.id CROSS JOIN UNNEST(l.arr) AS e ORDER BY e`)
		if len(rows3) != 2 || fmt.Sprint(rows3[0][1]) != "10" || fmt.Sprint(rows3[1][1]) != "20" {
			t.Fatalf("JOIN ON x = r.id CROSS JOIN UNNEST(l.arr) AS e got %v want [[2 10] [2 20]]", rows3)
		}
	})

	// 9. Fallible residual WHERE conjunct in JOIN must not be masked by later pushed conjunct.
	t.Run("join_residual_where_error_not_masked", func(t *testing.T) {
		rows, err := db.Query(`SELECT l.id, ROW_NUMBER() OVER () FROM rr_l l JOIN rr_r r ON l.id = r.id WHERE div(1, r.den) = 1 AND l.status = 999`)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil {
			t.Fatalf("expected division-by-zero error from residual WHERE, got nil")
		}
	})

	// 10. Nested FROM table-function arg sharing name with output column retains outer column.
	t.Run("lateral_from_tablefunc_shadowed_output_name", func(t *testing.T) {
		_, rows := queryAllRowsNormalized(t, db, `SELECT l.id, s.n FROM rr_l l CROSS JOIN LATERAL (SELECT g.n FROM generate_series(1, n) AS g(n)) AS s WHERE l.id = 1 ORDER BY s.n`)
		if len(rows) != 2 || fmt.Sprint(rows[0][1]) != "1" || fmt.Sprint(rows[1][1]) != "2" {
			t.Fatalf("got %v want [[1 1] [1 2]]", rows)
		}
	})

	// 11. JSON path segment matching source alias (payload.h.value AS h) must keep payload.
	t.Run("json_path_segment_matching_table_alias", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_jp (id BIGINT NOT NULL, payload JSONB) ENGINE = row`); err != nil {
			t.Fatalf("CREATE rr_jp: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rr_jp VALUES (1, '{"h":{"value":"ok"}}')`); err != nil {
			t.Fatalf("INSERT rr_jp: %v", err)
		}
		var v string
		var rn int64
		if err := db.QueryRow(`SELECT h.payload.h.value, ROW_NUMBER() OVER () FROM rr_jp h`).Scan(&v, &rn); err != nil {
			t.Fatalf("SELECT h.payload.h.value: %v", err)
		}
		if v != "ok" || rn != 1 {
			t.Fatalf("got (%q, %d), want (\"ok\", 1)", v, rn)
		}
	})

	// 12. GROUP BY input-column precedence when SELECT alias matches column name (both SELECT and HAVING subqueries).
	t.Run("groupby_input_column_precedence_over_scalar_alias", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_gb (k BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE rr_gb: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rr_gb VALUES (1), (2), (2)`); err != nil {
			t.Fatalf("INSERT rr_gb: %v", err)
		}
		_, rows1 := queryAllRowsNormalized(t, db, `SELECT (SELECT 1) AS k, COUNT(*) FROM rr_gb GROUP BY k ORDER BY COUNT(*)`)
		if len(rows1) != 2 {
			t.Fatalf("SELECT subquery: expected 2 groups (input column k has 2 distinct values), got %v", rows1)
		}
		_, rows2 := queryAllRowsNormalized(t, db, `SELECT 1 AS k, COUNT(*) FROM rr_gb GROUP BY k HAVING COUNT(*) >= (SELECT 1) ORDER BY COUNT(*)`)
		if len(rows2) != 2 {
			t.Fatalf("HAVING subquery: expected 2 groups (input column k has 2 distinct values), got %v", rows2)
		}
	})

	// 13. Inner JSON arrow alias shadowing outer omit-PK alias must NOT demand outer _doc.
	t.Run("inner_json_arrow_alias_shadows_outer_omit_pk", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_outer_none (id BIGINT NOT NULL) ENGINE = column WITH (document_format = 'json', retained_payload = 'none', omit_primary_key_index = true) ORDER BY (id)`); err != nil {
			t.Fatalf("CREATE rr_outer_none: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE rr_inner_doc (id BIGINT NOT NULL, key TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE rr_inner_doc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rr_inner_doc VALUES (1, 'v')`); err != nil {
			t.Fatalf("INSERT rr_inner_doc: %v", err)
		}
		ndjsonPath := filepath.Join(dir, "outer_none.ndjson")
		if err := os.WriteFile(ndjsonPath, []byte("{\"id\":1}\n"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf(`COPY rr_outer_none FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
			t.Fatalf("COPY rr_outer_none: %v", err)
		}
		var id int64
		var v string
		if err := db.QueryRow(`SELECT h.id, (SELECT h->>'key' FROM rr_inner_doc h LIMIT 1) FROM rr_outer_none h`).Scan(&id, &v); err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if id != 1 || v != "v" {
			t.Fatalf("got (%d, %q), want (1, \"v\")", id, v)
		}
	})

	// 14. Nested derived FROM reusing outer alias preserves outer column.
	t.Run("lateral_derived_from_outer_scope", func(t *testing.T) {
		_, rows := queryAllRowsNormalized(t, db, `SELECT u.id, s.x FROM rr_l u CROSS JOIN LATERAL (SELECT u.x FROM (SELECT u.n AS x) u) s WHERE u.id = 1`)
		if len(rows) != 1 || fmt.Sprint(rows[0][1]) != "2" {
			t.Fatalf("got %v want [[1 2]]", rows)
		}
	})

	// 15. Correlated JSON_EXTRACT(t, '$.extra') inside LATERAL retains _doc.
	t.Run("lateral_correlated_json_extract_retains_doc", func(t *testing.T) {
		var id int64
		var got string
		if err := db.QueryRow(`SELECT t.id, s.x FROM rr_doc t CROSS JOIN LATERAL (SELECT JSON_EXTRACT(t, '$.extra') AS x) s`).Scan(&id, &got); err != nil {
			t.Fatalf("query failed: %v", err)
		}
		if id != 1 || !strings.Contains(got, "9") || !strings.Contains(got, "10") {
			t.Fatalf("got (%d, %q), want (1, \"[9,10]\")", id, got)
		}
	})

	// 16. Non-public schema-qualified 3-part references (app.t.n / s.t.v) retain the column after the qualifier.
	t.Run("non_public_schema_qualified_three_part_ident", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE app.t (id BIGINT NOT NULL, app BIGINT NOT NULL, n BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE app.t: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO app.t VALUES (1, 99, 42)`); err != nil {
			t.Fatalf("INSERT app.t: %v", err)
		}
		var n, rn int64
		if err := db.QueryRow(`SELECT app.t.n, ROW_NUMBER() OVER () FROM app.t`).Scan(&n, &rn); err != nil {
			t.Fatalf("SELECT app.t.n: %v", err)
		}
		if n != 42 || rn != 1 {
			t.Fatalf("app.t.n got (%d, %d), want (42, 1)", n, rn)
		}
		var id, n2, rn2 int64
		if err := db.QueryRow(`SELECT t.id, app.t.n, ROW_NUMBER() OVER () FROM app.t`).Scan(&id, &n2, &rn2); err != nil {
			t.Fatalf("SELECT t.id, app.t.n: %v", err)
		}
		if id != 1 || n2 != 42 || rn2 != 1 {
			t.Fatalf("t.id, app.t.n got (%d, %d, %d), want (1, 42, 1)", id, n2, rn2)
		}
	})

	// 17. Whole-document bare alias referenced inside LATERAL retains _doc.
	t.Run("lateral_whole_doc_bare_alias_retains_doc", func(t *testing.T) {
		var raw string
		if err := db.QueryRow(`SELECT s.raw FROM rr_doc d CROSS JOIN LATERAL (SELECT d AS raw, d.id AS keep) s`).Scan(&raw); err != nil {
			t.Fatalf("SELECT s.raw: %v", err)
		}
		if !strings.Contains(raw, "extra") || !strings.Contains(raw, "9") || !strings.Contains(raw, "10") {
			t.Fatalf("got raw=%q, expected document containing extra=[9,10]", raw)
		}
	})

	// 18. Unresolved unqualified column in omit-PK payload-free join fails closed with ErrPrimaryKeyIndexOmitted.
	t.Run("omit_pk_join_unresolved_unqual_col_fails_closed", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_hits_none (id BIGINT NOT NULL, regionid BIGINT NOT NULL) ENGINE = column WITH (document_format = 'json', retained_payload = 'none', omit_primary_key_index = true) ORDER BY (regionid, id)`); err != nil {
			t.Fatalf("CREATE rr_hits_none: %v", err)
		}
		ndjsonPath := filepath.Join(dir, "rr_hits_none.ndjson")
		if err := os.WriteFile(ndjsonPath, []byte("{\"id\":1,\"regionid\":7}\n"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		if _, err := db.Exec(fmt.Sprintf(`COPY rr_hits_none FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
			t.Fatalf("COPY rr_hits_none: %v", err)
		}
		rows, err := db.Query(`SELECT extra_undeclared, ROW_NUMBER() OVER () FROM rr_hits_none CROSS JOIN (SELECT 1 AS k) r`)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if !errors.Is(err, collections.ErrPrimaryKeyIndexOmitted) {
			t.Fatalf("expected ErrPrimaryKeyIndexOmitted for unresolved unqualified col in omit-PK join, got %v", err)
		}
		// Valid unqualified reference matching the other join source still succeeds.
		var rk, k, rn int64
		if err := db.QueryRow(`SELECT r.k, k, ROW_NUMBER() OVER () FROM rr_hits_none CROSS JOIN (SELECT 1 AS k) r`).Scan(&rk, &k, &rn); err != nil {
			t.Fatalf("valid unqualified join col failed: %v", err)
		}
		if rk != 1 || k != 1 || rn != 1 {
			t.Fatalf("got (%d, %d, %d), want (1, 1, 1)", rk, k, rn)
		}
	})

	// 19. Nested CTE definition inside LATERAL binds in the pre-source outer scope.
	t.Run("lateral_nested_cte_outer_scope", func(t *testing.T) {
		_, rows := queryAllRowsNormalized(t, db, `SELECT u.id, s.x FROM rr_l u CROSS JOIN LATERAL (WITH c AS (SELECT u.n AS x) SELECT u.x FROM c u) s WHERE u.id = 1`)
		if len(rows) != 1 || fmt.Sprint(rows[0][1]) != "2" {
			t.Fatalf("got %v want [[1 2]]", rows)
		}
	})

	// 20. Non-lateral nested JOIN source reusing outer alias preserves outer column.
	t.Run("lateral_nested_non_lateral_join_outer_scope", func(t *testing.T) {
		_, rows := queryAllRowsNormalized(t, db, `SELECT u.id, s.x FROM rr_l u CROSS JOIN LATERAL (SELECT u.x FROM (VALUES (0)) q(z) CROSS JOIN (SELECT u.n AS x) u) s WHERE u.id = 1`)
		if len(rows) != 1 || fmt.Sprint(rows[0][1]) != "2" {
			t.Fatalf("got %v want [[1 2]]", rows)
		}
	})

	// 21. Qualified undeclared JSON field on retained-document left table must not shadow right declared column.
	t.Run("join_qualified_doc_field_does_not_shadow_right_col", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_l_doc (id BIGINT NOT NULL) ENGINE = column WITH (document_format = 'json', retained_payload = 'non-column') ORDER BY (id)`); err != nil {
			t.Fatalf("CREATE rr_l_doc: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE rr_r_col (id BIGINT NOT NULL, x BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE rr_r_col: %v", err)
		}
		lDocCol, err := mgr.OpenCollection("rr_l_doc")
		if err != nil {
			t.Fatalf("OpenCollection rr_l_doc: %v", err)
		}
		if _, err := lDocCol.Insert([]byte("ld1"), []byte(`{"id":1,"x":100}`)); err != nil {
			t.Fatalf("insert rr_l_doc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rr_r_col VALUES (1, 200)`); err != nil {
			t.Fatalf("INSERT rr_r_col: %v", err)
		}
		var lx, bareX, rn int64
		if err := db.QueryRow(`SELECT l.x, x, ROW_NUMBER() OVER () FROM rr_l_doc l JOIN rr_r_col r ON l.id = r.id`).Scan(&lx, &bareX, &rn); err != nil {
			t.Fatalf("SELECT l.x, x: %v", err)
		}
		if lx != 100 || bareX != 200 || rn != 1 {
			t.Fatalf("got (l.x=%d, x=%d, rn=%d), want (100, 200, 1)", lx, bareX, rn)
		}
	})

	// 22. Session-mutating WHERE predicate (SET_CONFIG) must not be evaluated twice via pushdown.
	t.Run("set_config_where_evaluated_once", func(t *testing.T) {
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer conn.Close()
		var tmp string
		if err := conn.QueryRowContext(ctx, `SELECT set_config('application_name', 'base', false)`).Scan(&tmp); err != nil {
			t.Fatalf("reset application_name: %v", err)
		}
		rows, err := conn.QueryContext(ctx, `SELECT l.id, ROW_NUMBER() OVER () FROM rr_l l WHERE l.id = 1 AND set_config('application_name', current_setting('application_name') || 'x', false) <> ''`)
		if err != nil {
			t.Fatalf("query: %v", err)
		}
		cnt := 0
		for rows.Next() {
			cnt++
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		_ = rows.Close()
		if cnt != 1 {
			t.Fatalf("expected 1 row, got %d", cnt)
		}
		var got string
		if err := conn.QueryRowContext(ctx, `SELECT current_setting('application_name')`).Scan(&got); err != nil {
			t.Fatalf("current_setting: %v", err)
		}
		if got != "basex" {
			t.Fatalf("application_name=%q, want \"basex\" (must evaluate once, not twice)", got)
		}
	})

	// 23. Original table name qualifier alongside alias retains non-fallback column.
	t.Run("original_table_name_qualifier_with_alias", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE rr_items (id BIGINT NOT NULL, payload TEXT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE rr_items: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rr_items VALUES (1, 'hello')`); err != nil {
			t.Fatalf("INSERT rr_items: %v", err)
		}
		var payload string
		var rn int64
		if err := db.QueryRow(`SELECT rr_items.payload, ROW_NUMBER() OVER () FROM rr_items AS i`).Scan(&payload, &rn); err != nil {
			t.Fatalf("SELECT rr_items.payload: %v", err)
		}
		if payload != "hello" || rn != 1 {
			t.Fatalf("got (%q, %d), want (\"hello\", 1)", payload, rn)
		}
	})

	// 24. Session read in SELECT scalar subquery sees WHERE set_config mutation on same connection.
	t.Run("select_current_setting_not_hoisted_before_where_set_config", func(t *testing.T) {
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer conn.Close()
		var tmp string
		if err := conn.QueryRowContext(ctx, `SELECT set_config('application_name', 'before', false)`).Scan(&tmp); err != nil {
			t.Fatalf("reset application_name: %v", err)
		}
		var seen string
		if err := conn.QueryRowContext(ctx, `SELECT (SELECT current_setting('application_name')) FROM rr_l l WHERE l.id = 1 AND set_config('application_name', 'after', false) = 'after'`).Scan(&seen); err != nil {
			t.Fatalf("query: %v", err)
		}
		if seen != "after" {
			t.Fatalf("SELECT current_setting returned %q, want \"after\"", seen)
		}
	})

	// 25. Dotted lookup on decoded JSON string must return NULL instead of reparsing string as object.
	t.Run("decoded_json_string_not_reparsed_as_object", func(t *testing.T) {
		var sVal, oVal any
		if err := db.QueryRow(`SELECT s.j.k, o.j.k FROM (VALUES ('{"a":"{\"k\":1}"}'::jsonb -> 'a')) AS s(j), (VALUES ('{"a":{"k":2}}'::jsonb -> 'a')) AS o(j)`).Scan(&sVal, &oVal); err != nil {
			t.Fatalf("query: %v", err)
		}
		if sVal != nil {
			t.Fatalf("expected NULL for JSON string dotted lookup s.j.k, got %#v", sVal)
		}
		if fmt.Sprint(oVal) != "2" {
			t.Fatalf("expected 2 for JSON object dotted lookup o.j.k, got %#v", oVal)
		}
	})
}

func BenchmarkOmitPKExtended_AnalyticalQueries(b *testing.B) {
	dir := b.TempDir()
	_, db, closeFn := jsonbenchOpenDBWithCopy(&testing.T{}, dir, true)
	defer closeFn()

	createSQL := func(table string, omitPK bool) string {
		extraOpts := ""
		if omitPK {
			extraOpts = `,
    retained_payload = 'none',
    omit_primary_key_index = true`
		}
		return fmt.Sprintf(`CREATE TABLE %s (
    watchid BIGINT NOT NULL,
    advengineid BIGINT NOT NULL,
    eventdate TEXT NOT NULL,
    eventtime BIGINT NOT NULL,
    regionid BIGINT NOT NULL,
    userid BIGINT NOT NULL,
    resolutionwidth BIGINT NOT NULL,
    searchphrase TEXT NOT NULL,
    url TEXT NOT NULL,
    unusedpada TEXT NOT NULL,
    unusedpadb TEXT NOT NULL,
    unusedpadc BIGINT NOT NULL,
    unusedpadd BIGINT NOT NULL
) ENGINE = column WITH (
    document_format = 'json'%s
) ORDER BY (eventdate, regionid, userid, eventtime)`, table, extraOpts)
	}
	if _, err := db.Exec(createSQL("hits_pk", false)); err != nil {
		b.Fatalf("CREATE hits_pk: %v", err)
	}
	if _, err := db.Exec(createSQL("hits_none", true)); err != nil {
		b.Fatalf("CREATE hits_none: %v", err)
	}
	ndjsonPath := filepath.Join(dir, "bench.ndjson")
	f, err := os.Create(ndjsonPath)
	if err != nil {
		b.Fatalf("create: %v", err)
	}
	pad := strings.Repeat("p", 128)
	enc := json.NewEncoder(f)
	for i := 0; i < 4000; i++ {
		_ = enc.Encode(omitPKTestRow{
			WatchID:         int64(i),
			AdvEngineID:     int64(i % 5),
			EventDate:       fmt.Sprintf("2013-07-%02d", 1+(i%15)),
			EventTime:       int64(1372636800 + i),
			RegionID:        int64(i % 20),
			UserID:          int64(i % 200),
			ResolutionWidth: int64(800 + (i%8)*100),
			SearchPhrase:    fmt.Sprintf("q%d", i%30),
			URL:             fmt.Sprintf("https://example.com/%d", i%100),
			UnusedPadA:      pad,
			UnusedPadB:      pad,
			UnusedPadC:      int64(i),
			UnusedPadD:      int64(i * 2),
		})
	}
	_ = f.Close()
	for _, tbl := range []string{"hits_pk", "hits_none"} {
		if _, err := db.Exec(fmt.Sprintf(`COPY %s FROM '%s' (FORMAT ndjson, COMPACT true)`, tbl, ndjsonPath)); err != nil {
			b.Fatalf("COPY %s: %v", tbl, err)
		}
	}

	benches := []struct {
		name string
		sql  string
	}{
		{
			name: "q054_scalar_avg_in_select",
			sql:  `SELECT regionid, AVG(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM %s) THEN 1.0 ELSE 0.0 END) FROM %s GROUP BY regionid ORDER BY regionid`,
		},
		{
			name: "q084_scalar_count_in_select",
			sql:  `SELECT advengineid, COUNT(*) * 1.0 / (SELECT COUNT(*) FROM %s) AS share FROM %s GROUP BY advengineid ORDER BY advengineid`,
		},
		{
			name: "q093_scalar_subquery_in_having",
			sql:  `SELECT regionid, COUNT(*) AS c FROM %s GROUP BY regionid HAVING COUNT(*) >= (SELECT AVG(cnt) FROM (SELECT COUNT(*) AS cnt FROM %s GROUP BY regionid) t) ORDER BY regionid`,
		},
		{
			name: "q100_small_cte_join",
			sql:  `WITH v AS (SELECT DISTINCT userid FROM %s WHERE regionid = 3 LIMIT 5) SELECT h.regionid, COUNT(*) FROM %s h JOIN v ON h.userid = v.userid GROUP BY h.regionid ORDER BY h.regionid`,
		},
	}

	for _, bc := range benches {
		for _, tbl := range []string{"hits_pk", "hits_none"} {
			q := fmt.Sprintf(bc.sql, tbl, tbl)
			b.Run(bc.name+"/"+tbl, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					rows, err := db.Query(q)
					if err != nil {
						b.Fatalf("query: %v", err)
					}
					for rows.Next() {
					}
					if err := rows.Err(); err != nil {
						b.Fatalf("rows.Err: %v", err)
					}
					_ = rows.Close()
				}
			})
		}
	}
}
