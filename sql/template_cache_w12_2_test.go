package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

func TestW12_2_AutoParamEquivalence(t *testing.T) {
	t.Run("NormalizeCases", func(t *testing.T) {
		longStr := strings.Repeat("a", maxAutoParamStringLen+1)
		cases := []struct {
			name       string
			sql        string
			wantOK     bool
			wantTpl    string
			wantParams []query.Value
		}{
			{
				name:       "select_where_int",
				sql:        "SELECT val FROM items WHERE id = 42",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE id = $1",
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:       "select_where_for_update",
				sql:        "SELECT val FROM items WHERE id = 42 FOR UPDATE",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE id = $1 FOR UPDATE",
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:       "select_where_for_share",
				sql:        "SELECT val FROM items WHERE id = 42 FOR SHARE",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE id = $1 FOR SHARE",
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:       "update_binary_minus_and_where",
				sql:        "UPDATE items SET val = val - 17 WHERE id = 42",
				wantOK:     true,
				wantTpl:    "UPDATE items SET val = val - $1 WHERE id = $2",
				wantParams: []query.Value{query.Int64Value(17), query.Int64Value(42)},
			},
			{
				name:       "update_unary_minus",
				sql:        "UPDATE items SET val = -5 WHERE id = 42",
				wantOK:     true,
				wantTpl:    "UPDATE items SET val = $1 WHERE id = $2",
				wantParams: []query.Value{query.Int64Value(-5), query.Int64Value(42)},
			},
			{
				name:       "update_binary_minus_unary_minus",
				sql:        "UPDATE items SET val = val - -5 WHERE id = 42",
				wantOK:     true,
				wantTpl:    "UPDATE items SET val = val - $1 WHERE id = $2",
				wantParams: []query.Value{query.Int64Value(-5), query.Int64Value(42)},
			},
			{
				name:       "insert_values_int_and_string",
				sql:        "INSERT INTO events (a, b, tag) VALUES (1, 2, 'abc')",
				wantOK:     true,
				wantTpl:    "INSERT INTO events (a, b, tag) VALUES ($1, $2, $3)",
				wantParams: []query.Value{query.Int64Value(1), query.Int64Value(2), query.StringValue("abc")},
			},
			{
				name:       "insert_values_empty_string",
				sql:        "INSERT INTO events (a, tag) VALUES (1, '')",
				wantOK:     true,
				wantTpl:    "INSERT INTO events (a, tag) VALUES ($1, $2)",
				wantParams: []query.Value{query.Int64Value(1), query.StringValue("")},
			},
			{
				name:       "delete_where",
				sql:        "DELETE FROM events WHERE id = 99",
				wantOK:     true,
				wantTpl:    "DELETE FROM events WHERE id = $1",
				wantParams: []query.Value{query.Int64Value(99)},
			},
			{
				name:       "select_projection_literal_preserved_where_parameterized",
				sql:        "SELECT 1 FROM items WHERE id = 42",
				wantOK:     true,
				wantTpl:    "SELECT 1 FROM items WHERE id = $1",
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:       "quote_aware_double_colon_inside_string",
				sql:        "SELECT val FROM items WHERE tag = 'foo::bar'",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE tag = $1",
				wantParams: []query.Value{query.StringValue("foo::bar")},
			},
			{
				name:       "quote_aware_keyword_inside_string",
				sql:        "SELECT val FROM items WHERE tag = 'ORDER BY 1 LIMIT 5'",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE tag = $1",
				wantParams: []query.Value{query.StringValue("ORDER BY 1 LIMIT 5")},
			},
			{
				name:       "double_quoted_keyword_identifier",
				sql:        `SELECT val FROM items WHERE "order" = 42`,
				wantOK:     true,
				wantTpl:    `SELECT val FROM items WHERE "order" = $1`,
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:       "float_preserved_int_parameterized",
				sql:        "UPDATE items SET score = score * 1.05 WHERE id = 42",
				wantOK:     true,
				wantTpl:    "UPDATE items SET score = score * 1.05 WHERE id = $1",
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:       "trailing_semicolon",
				sql:        "SELECT val FROM items WHERE id = 42;  ",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE id = $1;  ",
				wantParams: []query.Value{query.Int64Value(42)},
			},
			{
				name:    "max_16_literals_ok",
				sql:     "INSERT INTO t VALUES (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16)",
				wantOK:  true,
				wantTpl: "INSERT INTO t VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
				wantParams: []query.Value{
					query.Int64Value(1), query.Int64Value(2), query.Int64Value(3), query.Int64Value(4),
					query.Int64Value(5), query.Int64Value(6), query.Int64Value(7), query.Int64Value(8),
					query.Int64Value(9), query.Int64Value(10), query.Int64Value(11), query.Int64Value(12),
					query.Int64Value(13), query.Int64Value(14), query.Int64Value(15), query.Int64Value(16),
				},
			},
			{
				name:       "xor_spaced_negative_literal",
				sql:        "SELECT val FROM items WHERE val # -1 = -101",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE val # $1 = $2",
				wantParams: []query.Value{query.Int64Value(-1), query.Int64Value(-101)},
			},
			{
				name:       "where_in_list_still_normalizes",
				sql:        "SELECT val FROM items WHERE id IN (1, 2)",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE id IN ($1, $2)",
				wantParams: []query.Value{query.Int64Value(1), query.Int64Value(2)},
			},
			{
				name:       "where_nested_parens_still_normalizes",
				sql:        "SELECT val FROM items WHERE (id = 1 AND (val = 2))",
				wantOK:     true,
				wantTpl:    "SELECT val FROM items WHERE (id = $1 AND (val = $2))",
				wantParams: []query.Value{query.Int64Value(1), query.Int64Value(2)},
			},
			{
				name:       "insert_cols_without_space_still_normalizes",
				sql:        "INSERT INTO items(id, val) VALUES (1, 2)",
				wantOK:     true,
				wantTpl:    "INSERT INTO items(id, val) VALUES ($1, $2)",
				wantParams: []query.Value{query.Int64Value(1), query.Int64Value(2)},
			},
			{
				name:       "select_list_func_call_with_where_literal",
				sql:        "SELECT ov(1) FROM items WHERE id = 2",
				wantOK:     true,
				wantTpl:    "SELECT ov(1) FROM items WHERE id = $1",
				wantParams: []query.Value{query.Int64Value(2)},
			},
			{
				name:       "update_set_tuple_still_normalizes",
				sql:        "UPDATE items SET (val, tag) = (1, 'a') WHERE id = 2",
				wantOK:     true,
				wantTpl:    "UPDATE items SET (val, tag) = ($1, $2) WHERE id = $3",
				wantParams: []query.Value{query.Int64Value(1), query.StringValue("a"), query.Int64Value(2)},
			},
			{name: "bail_func_call_in_where", sql: "SELECT id FROM items WHERE ov(1) = 2", wantOK: false},
			{name: "bail_func_call_in_where_spaced", sql: "SELECT id FROM items WHERE ov (1) = 2", wantOK: false},
			{name: "bail_func_call_in_where_quoted", sql: `SELECT id FROM items WHERE "ov"(1) = 2`, wantOK: false},
			{name: "bail_func_call_in_where_qualified", sql: "SELECT id FROM items WHERE public.ov(1) = 2", wantOK: false},
			{name: "bail_func_call_in_set", sql: "UPDATE items SET val = ov(1) WHERE id = 2", wantOK: false},
			{name: "bail_func_call_in_values", sql: "INSERT INTO items (id, val) VALUES (1, ov(2))", wantOK: false},
			{name: "bail_unreserved_func_set_in_where", sql: "SELECT id FROM items WHERE set(1) = 2", wantOK: false},
			{name: "bail_unreserved_func_set_in_set", sql: "UPDATE items SET val = set(1) WHERE id = 2", wantOK: false},
			{name: "bail_unreserved_func_values_in_values", sql: "INSERT INTO items (id, val) VALUES (1, values(2))", wantOK: false},
			{name: "bail_hash_minus_operator", sql: "SELECT val FROM items WHERE val#-1 = -101", wantOK: false},
			{name: "bail_select_1", sql: "SELECT 1", wantOK: false},
			{name: "bail_order_by", sql: "SELECT val FROM items WHERE id = 42 ORDER BY 1", wantOK: false},
			{name: "bail_group_by", sql: "SELECT val FROM items WHERE id = 42 GROUP BY 1", wantOK: false},
			{name: "bail_limit", sql: "SELECT val FROM items WHERE id = 42 LIMIT 5", wantOK: false},
			{name: "bail_offset", sql: "SELECT val FROM items WHERE id = 42 OFFSET 5", wantOK: false},
			{name: "bail_returning", sql: "UPDATE items SET val = 1 WHERE id = 42 RETURNING id", wantOK: false},
			{name: "bail_for_update_nowait", sql: "SELECT val FROM items WHERE id = 42 FOR UPDATE NOWAIT", wantOK: false},
			{name: "bail_for_update_skip_locked", sql: "SELECT val FROM items WHERE id = 42 FOR UPDATE SKIP LOCKED", wantOK: false},
			{name: "bail_escaped_quote", sql: "SELECT val FROM items WHERE tag = 'O''Brien'", wantOK: false},
			{name: "bail_only_escaped_quote", sql: "SELECT val FROM items WHERE tag = ''''", wantOK: false},
			{name: "bail_cast", sql: "SELECT val FROM items WHERE id = CAST('123' AS INT)", wantOK: false},
			{name: "bail_double_colon", sql: "SELECT val FROM items WHERE id = '123'::int", wantOK: false},
			{name: "bail_min_int64", sql: "SELECT val FROM items WHERE id = -9223372036854775808", wantOK: false},
			{name: "bail_max_int64_plus_1", sql: "SELECT val FROM items WHERE id = 9223372036854775808", wantOK: false},
			{name: "bail_unary_minus_space", sql: "SELECT val FROM items WHERE id = - 5", wantOK: false},
			{name: "bail_dollar_param", sql: "SELECT val FROM items WHERE id = $1", wantOK: false},
			{name: "bail_qmark_param", sql: "SELECT val FROM items WHERE id = ?", wantOK: false},
			{name: "bail_line_comment", sql: "SELECT val FROM items WHERE id = 42 -- c", wantOK: false},
			{name: "bail_block_comment", sql: "SELECT val FROM items WHERE id = 42 /* c */", wantOK: false},
			{name: "bail_prefixed_string_E", sql: "SELECT val FROM items WHERE tag = E'abc'", wantOK: false},
			{name: "bail_prefixed_string_Uamp", sql: "SELECT val FROM items WHERE tag = U&'abc'", wantOK: false},
			{name: "bail_typed_string_literal", sql: "SELECT val FROM items WHERE d = DATE '2025-01-01'", wantOK: false},
			{name: "bail_json_arrow", sql: "SELECT val FROM items WHERE doc->'k' = 'v'", wantOK: false},
			{name: "bail_long_string", sql: "SELECT val FROM items WHERE tag = '" + longStr + "'", wantOK: false},
			{name: "bail_17_literals", sql: "INSERT INTO t VALUES (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17)", wantOK: false},
			{name: "bail_multi_statement", sql: "SELECT val FROM items WHERE id = 1; SELECT 2", wantOK: false},
			{name: "bail_null_keyword", sql: "SELECT val FROM items WHERE tag IS NOT NULL AND id = 1", wantOK: false},
			{name: "bail_like_keyword", sql: "SELECT val FROM items WHERE tag LIKE 'a%'", wantOK: false},
			{name: "bail_subquery_select", sql: "SELECT val FROM items WHERE id IN (SELECT id FROM other WHERE x = 1)", wantOK: false},
			{name: "bail_match_literal_arg", sql: "SELECT id FROM docs WHERE MATCH('body', 'hello')", wantOK: false},
			{name: "bail_vector_distance_literal_arg", sql: "SELECT id FROM docs WHERE VECTOR_DISTANCE('emb', '[1,2,3]') < 1", wantOK: false},
			{name: "bail_array_to_string", sql: "SELECT id FROM docs WHERE ARRAY_TO_STRING(tags, ',') = 'a,b'", wantOK: false},
			{name: "bail_json_query", sql: "SELECT id FROM docs WHERE JSON_QUERY(doc, '$.a') = '1'", wantOK: false},
		}

		var tplBuf [512]byte
		var paramsBuf [maxAutoParamLiterals]ParamValue
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tpl, params, ok := normalizeSimpleSQLTemplate(tc.sql, tplBuf[:0], paramsBuf[:0])
				if ok != tc.wantOK {
					t.Fatalf("normalizeSimpleSQLTemplate(%q) ok = %v, want %v (tpl=%q)", tc.sql, ok, tc.wantOK, string(tpl))
				}
				if !tc.wantOK {
					return
				}
				if string(tpl) != tc.wantTpl {
					t.Fatalf("tpl = %q, want %q", string(tpl), tc.wantTpl)
				}
				if len(params) != len(tc.wantParams) {
					t.Fatalf("len(params) = %d, want %d", len(params), len(tc.wantParams))
				}
				for i, want := range tc.wantParams {
					got := params[i].Val
					if got.Kind != want.Kind {
						t.Fatalf("param[%d].Kind = %v, want %v", i, got.Kind, want.Kind)
					}
					switch want.Kind {
					case query.KindInt64:
						if got.I64 != want.I64 {
							t.Fatalf("param[%d].I64 = %d, want %d", i, got.I64, want.I64)
						}
					case query.KindString:
						if got.AsString() != want.AsString() {
							t.Fatalf("param[%d].String = %q, want %q", i, got.AsString(), want.AsString())
						}
					}
				}
			})
		}
	})

	t.Run("ExecutionParityAndTriggers", func(t *testing.T) {
		_, conn := w11_2_openTestConnector(t)
		sess, err := conn.OpenDirectSession()
		if err != nil {
			t.Fatalf("OpenDirectSession: %v", err)
		}
		defer sess.Close()
		ctx := context.Background()

		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT NOT NULL)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_items: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_events (id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL, note TEXT NOT NULL)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_events: %v", err)
		}

		// Seed rows using varying literals through DirectSession auto-param.
		seedStmts := []string{
			`INSERT INTO w12_items (id, val, tag) VALUES (1, 100, 'alpha')`,
			`INSERT INTO w12_items (id, val, tag) VALUES (2, 200, 'foo::bar')`,
			`INSERT INTO w12_items (id, val, tag) VALUES (3, 300, 'O''Brien')`,
			fmt.Sprintf(`INSERT INTO w12_items (id, val, tag) VALUES (%d, -50, 'min')`, math.MinInt64),
			`INSERT INTO w12_items (id, val, tag) VALUES (4, 400, '')`,
		}
		for _, q := range seedStmts {
			n, err := sess.ExecDirect(ctx, q, nil, nil)
			if err != nil || n != 1 {
				t.Fatalf("ExecDirect(%q) = (%d, %v), want (1, nil)", q, n, err)
			}
		}

		queryOne := func(sqlStr string, useUncached bool) ([]string, [][]any) {
			t.Helper()
			var pre Stmt
			if useUncached {
				var err error
				pre, err = ParseUncached(sqlStr)
				if err != nil {
					t.Fatalf("ParseUncached(%q): %v", sqlStr, err)
				}
			}
			var gotCols []string
			var gotRows [][]any
			_, err := sess.QueryDirect(ctx, sqlStr, pre, nil,
				func(cols []string) error {
					gotCols = append([]string(nil), cols...)
					return nil
				},
				func(vals []query.Value) error {
					row := make([]any, len(vals))
					for i, v := range vals {
						switch v.Kind {
						case query.KindInt64:
							row[i] = v.I64
						case query.KindString:
							row[i] = v.AsString()
						default:
							row[i] = v.Kind
						}
					}
					gotRows = append(gotRows, row)
					return nil
				},
			)
			if err != nil {
				t.Fatalf("QueryDirect(%q, uncached=%v): %v", sqlStr, useUncached, err)
			}
			return gotCols, gotRows
		}

		parityQueries := []string{
			`SELECT id, val, tag FROM w12_items WHERE id = 1`,
			`SELECT id, val, tag FROM w12_items WHERE id = 2`,
			`SELECT id, val, tag FROM w12_items WHERE tag = 'foo::bar'`,
			`SELECT id, val, tag FROM w12_items WHERE tag = 'O''Brien'`,
			`SELECT id, val, tag FROM w12_items WHERE tag = ''`,
			fmt.Sprintf(`SELECT id, val, tag FROM w12_items WHERE id = %d`, math.MinInt64),
			`SELECT 1`,
			`SELECT 1 FROM w12_items WHERE id = 1`,
			`SELECT id, val FROM w12_items WHERE id = CAST('2' AS INT)`,
			`SELECT id, val FROM w12_items WHERE id = '2'::int`,
			`SELECT id, val FROM w12_items WHERE id > 0 ORDER BY 1 LIMIT 2`,
			`SELECT id, val FROM w12_items WHERE val # -1 = -101`,
		}
		for _, q := range parityQueries {
			c1, r1 := queryOne(q, false)
			c2, r2 := queryOne(q, true)
			if !reflect.DeepEqual(c1, c2) || !reflect.DeepEqual(r1, r2) {
				t.Fatalf("parity mismatch for %q:\n  auto:     cols=%v rows=%v\n  uncached: cols=%v rows=%v", q, c1, r1, c2, r2)
			}
		}
		// Verify contiguous '#-' is not split into '#' + '-1' (must match ParseUncached error/result verbatim).
		qHashMinus := `SELECT id, val FROM w12_items WHERE val#-1 = -101`
		preHM, errHMParse := ParseUncached(qHashMinus)
		_, errHMAuto := sess.QueryDirect(ctx, qHashMinus, nil, nil, nil, nil)
		var errHMUncached error
		if errHMParse != nil {
			errHMUncached = errHMParse
		} else {
			_, errHMUncached = sess.QueryDirect(ctx, qHashMinus, preHM, nil, nil, nil)
		}
		if errHMAuto == nil || errHMUncached == nil || errHMAuto.Error() != errHMUncached.Error() {
			t.Fatalf("hash-minus parity mismatch for %q:\n  auto:     %v\n  uncached: %v", qHashMinus, errHMAuto, errHMUncached)
		}

		// Transactional SELECT ... FOR UPDATE + UPDATE (binary minus & unary minus) + INSERT + DELETE.
		if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		cSel, rSel := queryOne(`SELECT val FROM w12_items WHERE id = 1 FOR UPDATE`, false)
		if !reflect.DeepEqual(cSel, []string{"val"}) || !reflect.DeepEqual(rSel, [][]any{{int64(100)}}) {
			t.Fatalf("FOR UPDATE got cols=%v rows=%v", cSel, rSel)
		}
		if n, err := sess.ExecDirect(ctx, `UPDATE w12_items SET val = val - 17 WHERE id = 1`, nil, nil); err != nil || n != 1 {
			t.Fatalf("UPDATE binary minus: n=%d err=%v", n, err)
		}
		if n, err := sess.ExecDirect(ctx, `UPDATE w12_items SET val = -5 WHERE id = 2`, nil, nil); err != nil || n != 1 {
			t.Fatalf("UPDATE unary minus: n=%d err=%v", n, err)
		}
		if n, err := sess.ExecDirect(ctx, `INSERT INTO w12_events (id, src, dst, note) VALUES (10, 1, 2, 'moved')`, nil, nil); err != nil || n != 1 {
			t.Fatalf("INSERT event: n=%d err=%v", n, err)
		}
		if n, err := sess.ExecDirect(ctx, `DELETE FROM w12_items WHERE id = 4`, nil, nil); err != nil || n != 1 {
			t.Fatalf("DELETE item: n=%d err=%v", n, err)
		}
		// Also verify RETURNING bailout path in tx.
		cRet, rRet := queryOne(`UPDATE w12_items SET val = val + 1 WHERE id = 1 RETURNING id, val`, false)
		if !reflect.DeepEqual(cRet, []string{"id", "val"}) || !reflect.DeepEqual(rRet, [][]any{{int64(1), int64(84)}}) {
			t.Fatalf("UPDATE RETURNING got cols=%v rows=%v", cRet, rRet)
		}
		if err := sess.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		// Verify committed state.
		_, r1 := queryOne(`SELECT val FROM w12_items WHERE id = 1`, true)
		_, r2 := queryOne(`SELECT val FROM w12_items WHERE id = 2`, true)
		_, r4 := queryOne(`SELECT val FROM w12_items WHERE id = 4`, true)
		_, rev := queryOne(`SELECT src, dst, note FROM w12_events WHERE id = 10`, true)
		if !reflect.DeepEqual(r1, [][]any{{int64(84)}}) {
			t.Fatalf("id=1 val=%v, want 84", r1)
		}
		if !reflect.DeepEqual(r2, [][]any{{int64(-5)}}) {
			t.Fatalf("id=2 val=%v, want -5", r2)
		}
		if len(r4) != 0 {
			t.Fatalf("id=4 still exists: %v", r4)
		}
		if !reflect.DeepEqual(rev, [][]any{{int64(1), int64(2), "moved"}}) {
			t.Fatalf("event id=10 = %v", rev)
		}

		// Verify BEFORE UPDATE FOR EACH ROW trigger works under auto-param in tx.
		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_trig_log (c BIGINT)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_trig_log: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE FUNCTION w12_log_upd() RETURNS TRIGGER LANGUAGE SQL AS 'INSERT INTO w12_trig_log (c) VALUES (1)'`, nil, nil); err != nil {
			t.Fatalf("CREATE FUNCTION: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TRIGGER w12_items_bu BEFORE UPDATE ON w12_items FOR EACH ROW EXECUTE FUNCTION w12_log_upd()`, nil, nil); err != nil {
			t.Fatalf("CREATE TRIGGER: %v", err)
		}
		if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx trigger: %v", err)
		}
		if n, err := sess.ExecDirect(ctx, `UPDATE w12_items SET val = val + 10 WHERE id = 1`, nil, nil); err != nil || n != 1 {
			t.Fatalf("UPDATE with trigger: n=%d err=%v", n, err)
		}
		if err := sess.Commit(); err != nil {
			t.Fatalf("Commit trigger: %v", err)
		}
		_, rLog := queryOne(`SELECT c FROM w12_trig_log`, true)
		if len(rLog) != 1 {
			t.Fatalf("trigger log rows = %v, want 1 row", rLog)
		}
	})

	t.Run("BeforeRowTriggerTypedUint64AboveMaxInt64", func(t *testing.T) {
		_, conn := w11_2_openTestConnector(t)
		sess, err := conn.OpenDirectSession()
		if err != nil {
			t.Fatalf("OpenDirectSession: %v", err)
		}
		defer sess.Close()
		ctx := context.Background()

		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_u64_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_u64_items: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_u64_log (c BIGINT)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_u64_log: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE FUNCTION w12_u64_trig_fn() RETURNS TRIGGER LANGUAGE SQL AS 'INSERT INTO w12_u64_log (c) VALUES (1)'`, nil, nil); err != nil {
			t.Fatalf("CREATE FUNCTION: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TRIGGER w12_u64_bu BEFORE UPDATE ON w12_u64_items FOR EACH ROW EXECUTE FUNCTION w12_u64_trig_fn()`, nil, nil); err != nil {
			t.Fatalf("CREATE TRIGGER BEFORE UPDATE: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TRIGGER w12_u64_bd BEFORE DELETE ON w12_u64_items FOR EACH ROW EXECUTE FUNCTION w12_u64_trig_fn()`, nil, nil); err != nil {
			t.Fatalf("CREATE TRIGGER BEFORE DELETE: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `INSERT INTO w12_u64_items (id, val) VALUES (1, 10), (2, 20)`, nil, nil); err != nil {
			t.Fatalf("INSERT seed: %v", err)
		}

		// Partitioned table with BEFORE UPDATE FOR EACH ROW trigger on child.
		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_u64_part (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) PARTITION BY RANGE (id)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_u64_part: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_u64_part_p1 PARTITION OF w12_u64_part FOR VALUES FROM (0) TO (100)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_u64_part_p1: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TRIGGER w12_u64_part_bu BEFORE UPDATE ON w12_u64_part_p1 FOR EACH ROW EXECUTE FUNCTION w12_u64_trig_fn()`, nil, nil); err != nil {
			t.Fatalf("CREATE TRIGGER partition child BEFORE UPDATE: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `INSERT INTO w12_u64_part (id, val) VALUES (1, 10)`, nil, nil); err != nil {
			t.Fatalf("INSERT part seed: %v", err)
		}

		hugeU64 := uint64(math.MaxInt64) + 42
		u64Params := []ParamValue{{Val: query.Uint64Value(hugeU64)}}

		mustParse := func(q string) Stmt {
			t.Helper()
			st, err := ParseUncached(q)
			if err != nil {
				t.Fatalf("ParseUncached(%q): %v", q, err)
			}
			return st
		}

		if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx: %v", err)
		}

		// 1. UPDATE without FROM + BEFORE UPDATE FOR EACH ROW trigger.
		updStmt := mustParse(`UPDATE w12_u64_items SET val = val + 1 WHERE val < $1 AND id = 1`)
		if n, err := sess.ExecDirectParams(ctx, "", updStmt, u64Params); err != nil || n != 1 {
			t.Fatalf("UPDATE with uint64 > MaxInt64 + BEFORE ROW trigger: n=%d err=%v", n, err)
		}

		// 2. UPDATE ... RETURNING + BEFORE UPDATE FOR EACH ROW trigger.
		updRetStmt := mustParse(`UPDATE w12_u64_items SET val = val + 1 WHERE val < $1 AND id = 1 RETURNING id`)
		if n, err := sess.QueryDirectParams(ctx, "", updRetStmt, u64Params, nil, nil); err != nil || n != 1 {
			t.Fatalf("UPDATE RETURNING with uint64 > MaxInt64 + BEFORE ROW trigger: n=%d err=%v", n, err)
		}

		// 3. DELETE without USING + BEFORE DELETE FOR EACH ROW trigger.
		delStmt := mustParse(`DELETE FROM w12_u64_items WHERE val < $1 AND id = 1`)
		if n, err := sess.ExecDirectParams(ctx, "", delStmt, u64Params); err != nil || n != 1 {
			t.Fatalf("DELETE with uint64 > MaxInt64 + BEFORE ROW trigger: n=%d err=%v", n, err)
		}

		// 4. DELETE ... RETURNING + BEFORE DELETE FOR EACH ROW trigger.
		delRetStmt := mustParse(`DELETE FROM w12_u64_items WHERE val < $1 AND id = 2 RETURNING id`)
		if n, err := sess.QueryDirectParams(ctx, "", delRetStmt, u64Params, nil, nil); err != nil || n != 1 {
			t.Fatalf("DELETE RETURNING with uint64 > MaxInt64 + BEFORE ROW trigger: n=%d err=%v", n, err)
		}

		// 5. Partition-child UPDATE + BEFORE UPDATE FOR EACH ROW trigger.
		partUpdStmt := mustParse(`UPDATE w12_u64_part SET val = val + 1 WHERE val < $1 AND id = 1`)
		if n, err := sess.ExecDirectParams(ctx, "", partUpdStmt, u64Params); err != nil || n != 1 {
			t.Fatalf("partition UPDATE with uint64 > MaxInt64 + BEFORE ROW trigger: n=%d err=%v", n, err)
		}

		// 6. Partition-child UPDATE ... RETURNING + BEFORE UPDATE FOR EACH ROW trigger.
		partUpdRetStmt := mustParse(`UPDATE w12_u64_part SET val = val + 1 WHERE val < $1 AND id = 1 RETURNING id`)
		if n, err := sess.QueryDirectParams(ctx, "", partUpdRetStmt, u64Params, nil, nil); err != nil || n != 1 {
			t.Fatalf("partition UPDATE RETURNING with uint64 > MaxInt64 + BEFORE ROW trigger: n=%d err=%v", n, err)
		}

		if err := sess.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		var trigCount int64
		if _, err := sess.QueryDirect(ctx, `SELECT COUNT(*) FROM w12_u64_log`, nil, nil, nil, func(vals []query.Value) error {
			trigCount = vals[0].I64
			return nil
		}); err != nil {
			t.Fatalf("SELECT COUNT(*) FROM w12_u64_log: %v", err)
		}
		if trigCount != 6 {
			t.Fatalf("trigger log count = %d, want 6", trigCount)
		}
	})

	t.Run("OverloadedSQLFunctionsParity", func(t *testing.T) {
		_, conn := w11_2_openTestConnector(t)
		sess, err := conn.OpenDirectSession()
		if err != nil {
			t.Fatalf("OpenDirectSession: %v", err)
		}
		defer sess.Close()
		ctx := context.Background()

		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_ov_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `INSERT INTO w12_ov_items (id, val) VALUES (1, 10), (2, 20)`, nil, nil); err != nil {
			t.Fatalf("INSERT: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE FUNCTION w12_ov(x INT) RETURNS INT LANGUAGE SQL AS 'SELECT x + 1'`, nil, nil); err != nil {
			t.Fatalf("CREATE FUNCTION w12_ov(INT): %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE FUNCTION w12_ov(x TEXT) RETURNS INT LANGUAGE SQL AS 'SELECT 2'`, nil, nil); err != nil {
			t.Fatalf("CREATE FUNCTION w12_ov(TEXT): %v", err)
		}
		// Unreserved keyword function name ("set") with same-arity overloads.
		if _, err := sess.ExecDirect(ctx, `CREATE FUNCTION set(x INT) RETURNS INT LANGUAGE SQL AS 'SELECT x + 1'`, nil, nil); err != nil {
			t.Fatalf("CREATE FUNCTION set(INT): %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE FUNCTION set(x TEXT) RETURNS INT LANGUAGE SQL AS 'SELECT 2'`, nil, nil); err != nil {
			t.Fatalf("CREATE FUNCTION set(TEXT): %v", err)
		}

		queryVals := func(sqlStr string, useUncached bool) []int64 {
			t.Helper()
			var pre Stmt
			if useUncached {
				var err error
				pre, err = ParseUncached(sqlStr)
				if err != nil {
					t.Fatalf("ParseUncached(%q): %v", sqlStr, err)
				}
			}
			var out []int64
			_, err := sess.QueryDirect(ctx, sqlStr, pre, nil, nil, func(vals []query.Value) error {
				out = append(out, vals[0].I64)
				return nil
			})
			if err != nil {
				t.Fatalf("QueryDirect(%q, uncached=%v): %v", sqlStr, useUncached, err)
			}
			return out
		}

		cases := []struct {
			sql  string
			want []int64
		}{
			{sql: `SELECT id FROM w12_ov_items WHERE w12_ov(1) = 2 AND id = 1`, want: []int64{1}},
			{sql: `SELECT id FROM w12_ov_items WHERE w12_ov('a') = 2 AND id = 2`, want: []int64{2}},
			{sql: `SELECT w12_ov(1) FROM w12_ov_items WHERE id = 2`, want: []int64{2}},
			{sql: `SELECT id FROM w12_ov_items WHERE set(1) = 2 AND id = 1`, want: []int64{1}},
			{sql: `SELECT id FROM w12_ov_items WHERE set('a') = 2 AND id = 2`, want: []int64{2}},
		}
		for _, tc := range cases {
			gotAuto := queryVals(tc.sql, false)
			gotUncached := queryVals(tc.sql, true)
			if !reflect.DeepEqual(gotAuto, gotUncached) || !reflect.DeepEqual(gotAuto, tc.want) {
				t.Fatalf("overload parity mismatch for %q: auto=%v uncached=%v want=%v", tc.sql, gotAuto, gotUncached, tc.want)
			}
		}
	})

	t.Run("NontrivialSQLFallbackTypedParams", func(t *testing.T) {
		_, conn := w11_2_openTestConnector(t)
		sess, err := conn.OpenDirectSession()
		if err != nil {
			t.Fatalf("OpenDirectSession: %v", err)
		}
		defer sess.Close()
		ctx := context.Background()

		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_fb_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tags TEXT[])`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}

		arrParam1 := ParamValue{Val: query.ArrayValue([]query.Value{query.StringValue("x"), query.StringValue("y")})}
		arrParam2 := ParamValue{Val: query.ArrayValue([]query.Value{query.StringValue("m"), query.StringValue("n")})}
		hugeU64Param := ParamValue{Val: query.Uint64Value(uint64(math.MaxInt64) + 42)}

		// Single statement with trailing '; -- comment' triggers !isTriviallySingleStatement fallback.
		if n, err := sess.ExecDirectParams(ctx, `INSERT INTO w12_fb_items (id, val, tags) VALUES (1, 10, $1); -- trailing comment`, nil, []ParamValue{arrParam1}); err != nil || n != 1 {
			t.Fatalf("INSERT array with trailing comment: n=%d err=%v", n, err)
		}
		if n, err := sess.ExecDirectParams(ctx, `UPDATE w12_fb_items SET val = val + 5 WHERE val < $1 AND id = 1; -- trailing comment`, nil, []ParamValue{hugeU64Param}); err != nil || n != 1 {
			t.Fatalf("UPDATE uint64 > MaxInt64 with trailing comment: n=%d err=%v", n, err)
		}

		// Multi-statement batch carrying BOTH array ParamValue and uint64 > MaxInt64 ParamValue.
		batchSQL := `INSERT INTO w12_fb_items (id, val, tags) VALUES (2, 20, $1); UPDATE w12_fb_items SET val = val + 7 WHERE val < $1 AND id = 2`
		if n, err := sess.ExecDirectParams(ctx, batchSQL, nil, []ParamValue{arrParam2, hugeU64Param}); err != nil || n != 1 {
			t.Fatalf("multi-statement batch typed params: n=%d err=%v", n, err)
		}

		type rowRes struct {
			id   int64
			val  int64
			tags string
		}
		var rows []rowRes
		if _, err := sess.QueryDirect(ctx, `SELECT id, val, ARRAY_TO_STRING(tags, ',') FROM w12_fb_items ORDER BY id`, nil, nil, nil, func(vals []query.Value) error {
			rows = append(rows, rowRes{id: vals[0].I64, val: vals[1].I64, tags: vals[2].AsString()})
			return nil
		}); err != nil {
			t.Fatalf("SELECT verify: %v", err)
		}
		want := []rowRes{
			{id: 1, val: 15, tags: "x,y"},
			{id: 2, val: 27, tags: "m,n"},
		}
		if !reflect.DeepEqual(rows, want) {
			t.Fatalf("fallback typed params rows = %+v, want %+v", rows, want)
		}
	})

	t.Run("SearchAndArrayToStringBailoutParity", func(t *testing.T) {
		backend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		mgr := collections.NewCollectionManager(backend)
		conn := NewConnector(mgr)
		t.Cleanup(func() {
			_ = conn.Close()
			_ = mgr.Close()
			_ = backend.Close()
		})
		sess, err := conn.OpenDirectSession()
		if err != nil {
			t.Fatalf("OpenDirectSession: %v", err)
		}
		defer sess.Close()
		ctx := context.Background()

		if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_search_docs (id BIGINT PRIMARY KEY, cat BIGINT NOT NULL, body TEXT NOT NULL, emb VECTOR, tags TEXT[])`, nil, nil); err != nil {
			t.Fatalf("CREATE TABLE w12_search_docs: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE INDEX w12_search_cat_idx ON w12_search_docs (cat)`, nil, nil); err != nil {
			t.Fatalf("CREATE INDEX cat: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE TEXT INDEX w12_search_body_idx ON w12_search_docs (body)`, nil, nil); err != nil {
			t.Fatalf("CREATE TEXT INDEX: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `CREATE VECTOR INDEX w12_search_emb_idx ON w12_search_docs (emb) WITH (dimensions = 3, metric = 'cosine')`, nil, nil); err != nil {
			t.Fatalf("CREATE VECTOR INDEX: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `INSERT INTO w12_search_docs (id, cat, body, emb, tags) VALUES (1, 10, 'hello world', ARRAY[1.0, 0.0, 0.0], ARRAY['a','b'])`, nil, nil); err != nil {
			t.Fatalf("INSERT search doc 1: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, `INSERT INTO w12_search_docs (id, cat, body, emb, tags) VALUES (2, 20, 'goodbye moon', ARRAY[0.0, 1.0, 0.0], ARRAY['c','d'])`, nil, nil); err != nil {
			t.Fatalf("INSERT search doc 2: %v", err)
		}

		queryIDs := func(sqlStr string, useUncached bool) []int64 {
			t.Helper()
			var pre Stmt
			if useUncached {
				var err error
				pre, err = ParseUncached(sqlStr)
				if err != nil {
					t.Fatalf("ParseUncached(%q): %v", sqlStr, err)
				}
			}
			var ids []int64
			_, err := sess.QueryDirect(ctx, sqlStr, pre, nil, nil, func(vals []query.Value) error {
				ids = append(ids, vals[0].I64)
				return nil
			})
			if err != nil {
				t.Fatalf("QueryDirect(%q, uncached=%v): %v", sqlStr, useUncached, err)
			}
			return ids
		}

		for _, q := range []string{
			`SELECT id FROM w12_search_docs WHERE MATCH('body', 'hello')`,
			`SELECT id, VECTOR_DISTANCE('emb', '[1,0,0]') AS d FROM w12_search_docs WHERE cat = 10`,
			`SELECT id FROM w12_search_docs WHERE ARRAY_TO_STRING(tags, ',') = 'a,b'`,
		} {
			gotAuto := queryIDs(q, false)
			gotUncached := queryIDs(q, true)
			if !reflect.DeepEqual(gotAuto, gotUncached) || !reflect.DeepEqual(gotAuto, []int64{1}) {
				t.Fatalf("search parity mismatch for %q: auto=%v uncached=%v want=[1]", q, gotAuto, gotUncached)
			}
		}
		// Also verify VECTOR_DISTANCE in WHERE bails out cleanly and preserves exact error (never fails with "expected identifier or string literal").
		qVecWhere := `SELECT id FROM w12_search_docs WHERE VECTOR_DISTANCE('emb', '[1,0,0]') < 0.5`
		preVec, err := ParseUncached(qVecWhere)
		if err != nil {
			t.Fatalf("ParseUncached(%q): %v", qVecWhere, err)
		}
		_, errAuto := sess.QueryDirect(ctx, qVecWhere, nil, nil, nil, nil)
		_, errUncached := sess.QueryDirect(ctx, qVecWhere, preVec, nil, nil, nil)
		if (errAuto == nil) != (errUncached == nil) || (errAuto != nil && errAuto.Error() != errUncached.Error()) {
			t.Fatalf("VECTOR_DISTANCE WHERE parity mismatch:\n  auto:     %v\n  uncached: %v", errAuto, errUncached)
		}
	})

	t.Run("SyntaxErrorPreservation", func(t *testing.T) {
		cache := NewParseCache(64)
		badQueries := []string{
			"SELECT FROM WHERE id = 42",
			"UPDATE items SET = 5 WHERE id = 1",
			"INSERT INTO items VALUES (1, 'unterminated",
			"DELETE FROM items WHERE id = 1 + * 2",
		}
		var paramsBuf [maxAutoParamLiterals]ParamValue
		for _, q := range badQueries {
			_, wantErr := ParseUncached(q)
			if wantErr == nil {
				t.Fatalf("expected ParseUncached(%q) to fail", q)
			}
			if _, _, ok := parseAutoParameterizedWithCache(cache, q, nil, paramsBuf[:0]); ok {
				t.Fatalf("expected parseAutoParameterizedWithCache(%q) to bail out on syntax error", q)
			}
			_, gotErr := parseEphemeralWithCache(cache, q)
			if gotErr == nil || gotErr.Error() != wantErr.Error() {
				t.Fatalf("error mismatch for %q:\n  got:  %v\n  want: %v", q, gotErr, wantErr)
			}
		}
	})

	t.Run("NoEphemeralBufferRetention", func(t *testing.T) {
		cache := NewParseCache(64)
		raw := []byte("SELECT val FROM items WHERE tag = 'secret_val' AND id = 42")
		ephemeral := unsafe.String(&raw[0], len(raw))
		var paramsBuf [maxAutoParamLiterals]ParamValue

		stmt, params, ok := parseAutoParameterizedWithCache(cache, ephemeral, nil, paramsBuf[:0])
		if !ok || stmt == nil || len(params) != 2 {
			t.Fatalf("miss parse failed: ok=%v stmt=%v len(params)=%d", ok, stmt, len(params))
		}
		// Overwrite the ephemeral buffer completely before inspecting params & cache!
		for i := range raw {
			raw[i] = 'Z'
		}
		if got := params[0].Val.AsString(); got != "secret_val" {
			t.Fatalf("string ParamValue aliased ephemeral buffer: got %q, want %q", got, "secret_val")
		}
		if got := params[1].Val.I64; got != 42 {
			t.Fatalf("int ParamValue = %d, want 42", got)
		}
		// Verify the cached template key is intact and hits for a different literal.
		stmt2, params2, ok2 := parseAutoParameterizedWithCache(cache, "SELECT val FROM items WHERE tag = 'other' AND id = 99", nil, paramsBuf[:0])
		if !ok2 || stmt2 != stmt {
			t.Fatalf("expected cache hit returning same shared Stmt: ok=%v same=%v", ok2, stmt2 == stmt)
		}
		if params2[0].Val.AsString() != "other" || params2[1].Val.I64 != 99 {
			t.Fatalf("params2 = %+v", params2)
		}
	})

	t.Run("ZeroAllocOnTemplateHitWithIntParams", func(t *testing.T) {
		cache := NewParseCache(256)
		queries := []string{
			"SELECT val FROM items WHERE id = 100 FOR UPDATE",
			"SELECT val FROM items WHERE id = 200 FOR UPDATE",
			"SELECT val FROM items WHERE id IN (100, 200)",
			"SELECT val FROM items WHERE (id = 100 AND (val = 200))",
			"UPDATE items SET val = val - 17 WHERE id = 100",
			"UPDATE items SET val = val - 29 WHERE id = 200",
			"INSERT INTO events(src, dst, amt) VALUES (100, 200, 17)",
			"INSERT INTO events(src, dst, amt) VALUES (200, 300, 29)",
		}
		var paramsBuf [maxAutoParamLiterals]ParamValue
		// Warm up templates in ParseCache.
		for _, q := range queries {
			if _, _, ok := parseAutoParameterizedWithCache(cache, q, nil, paramsBuf[:0]); !ok {
				t.Fatalf("warmup failed for %q", q)
			}
		}

		idx := 0
		allocs := testing.AllocsPerRun(1000, func() {
			q := queries[idx%len(queries)]
			idx++
			stmt, params, ok := parseAutoParameterizedWithCache(cache, q, nil, paramsBuf[:0])
			if !ok || stmt == nil || len(params) == 0 {
				t.Fatalf("expected cache hit for %q", q)
			}
		})
		if allocs != 0 {
			t.Fatalf("parseAutoParameterizedWithCache hit allocated %.2f allocs/op, want 0", allocs)
		}
	})

	t.Run("ConcurrentRace", func(t *testing.T) {
		cache := NewParseCache(64)
		const workers = 8
		const iters = 300
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(id int) {
				defer wg.Done()
				var paramsBuf [maxAutoParamLiterals]ParamValue
				for i := 0; i < iters; i++ {
					n := id*iters + i
					q1 := "SELECT val FROM items WHERE id = " + strconv.Itoa(n) + " FOR UPDATE"
					stmt, params, ok := parseAutoParameterizedWithCache(cache, q1, nil, paramsBuf[:0])
					if !ok || stmt == nil || len(params) != 1 || params[0].Val.I64 != int64(n) {
						t.Errorf("concurrent select mismatch: ok=%v params=%v", ok, params)
						return
					}
					q2 := "INSERT INTO events (id, tag) VALUES (" + strconv.Itoa(n) + ", 'v" + strconv.Itoa(n%17) + "')"
					stmt2, params2, ok2 := parseAutoParameterizedWithCache(cache, q2, nil, paramsBuf[:0])
					if !ok2 || stmt2 == nil || len(params2) != 2 || params2[0].Val.I64 != int64(n) {
						t.Errorf("concurrent insert mismatch: ok=%v params=%v", ok2, params2)
						return
					}
					// Mix in bailouts and syntax errors.
					_, _, _ = parseAutoParameterizedWithCache(cache, "SELECT 1", nil, paramsBuf[:0])
					_, _, _ = parseAutoParameterizedWithCache(cache, "SELECT FROM WHERE id = "+strconv.Itoa(n), nil, paramsBuf[:0])
				}
			}(w)
		}
		wg.Wait()
	})
}

func BenchmarkW12_2_ParseAutoParamHit(b *testing.B) {
	const numQueries = 1024
	selectQueries := make([]string, numQueries)
	updateQueries := make([]string, numQueries)
	for i := 0; i < numQueries; i++ {
		selectQueries[i] = fmt.Sprintf("SELECT balance FROM ledger WHERE id = %d FOR UPDATE", i+1)
		updateQueries[i] = fmt.Sprintf("UPDATE ledger SET balance = balance - %d WHERE id = %d", (i%50)+1, i+1)
	}

	b.Run("AutoParamHit_SelectForUpdate", func(b *testing.B) {
		cache := NewParseCache(DefaultParseCacheCap)
		var paramsBuf [maxAutoParamLiterals]ParamValue
		_, _, ok := parseAutoParameterizedWithCache(cache, selectQueries[0], nil, paramsBuf[:0])
		if !ok {
			b.Fatal("warmup failed")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stmt, params, ok := parseAutoParameterizedWithCache(cache, selectQueries[i&(numQueries-1)], nil, paramsBuf[:0])
			if !ok || stmt == nil || len(params) != 1 {
				b.Fatal("unexpected miss")
			}
		}
	})

	b.Run("AutoParamHit_UpdateSetWhere", func(b *testing.B) {
		cache := NewParseCache(DefaultParseCacheCap)
		var paramsBuf [maxAutoParamLiterals]ParamValue
		_, _, ok := parseAutoParameterizedWithCache(cache, updateQueries[0], nil, paramsBuf[:0])
		if !ok {
			b.Fatal("warmup failed")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stmt, params, ok := parseAutoParameterizedWithCache(cache, updateQueries[i&(numQueries-1)], nil, paramsBuf[:0])
			if !ok || stmt == nil || len(params) != 2 {
				b.Fatal("unexpected miss")
			}
		}
	})

	b.Run("ParseEphemeral_VaryingLiterals", func(b *testing.B) {
		cache := NewParseCache(DefaultParseCacheCap)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			stmt, err := parseEphemeralWithCache(cache, updateQueries[i&(numQueries-1)])
			if err != nil || stmt == nil {
				b.Fatalf("parseEphemeralWithCache: %v", err)
			}
		}
	})
}

func BenchmarkW12_2_DirectSessionSimpleTxVaryingLiterals(b *testing.B) {
	_, conn := w11_2_openTestConnector(b)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()
	ctx := context.Background()

	if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_bench_rows (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`, nil, nil); err != nil {
		b.Fatalf("CREATE TABLE w12_bench_rows: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, `CREATE TABLE w12_bench_log (id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL, amt BIGINT NOT NULL)`, nil, nil); err != nil {
		b.Fatalf("CREATE TABLE w12_bench_log: %v", err)
	}

	const numRows = 512
	if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
		b.Fatalf("seed BeginTx: %v", err)
	}
	for i := 1; i <= numRows; i++ {
		q := fmt.Sprintf(`INSERT INTO w12_bench_rows (id, val) VALUES (%d, 1000000)`, i)
		if _, err := sess.ExecDirect(ctx, q, nil, nil); err != nil {
			_ = sess.Rollback()
			b.Fatalf("seed INSERT %d: %v", i, err)
		}
	}
	if err := sess.Commit(); err != nil {
		b.Fatalf("seed Commit: %v", err)
	}

	// Pre-format varying SQL strings outside the timed loop so benchmark
	// allocations reflect strictly SQL parsing + execution.
	const ringSize = 1024
	selQueries := make([]string, ringSize)
	updSrcQueries := make([]string, ringSize)
	updDstQueries := make([]string, ringSize)
	for i := 0; i < ringSize; i++ {
		src := (i % numRows) + 1
		dst := ((i + 1) % numRows) + 1
		amt := (i % 10) + 1
		selQueries[i] = fmt.Sprintf(`SELECT val FROM w12_bench_rows WHERE id = %d FOR UPDATE`, src)
		updSrcQueries[i] = fmt.Sprintf(`UPDATE w12_bench_rows SET val = val - %d WHERE id = %d`, amt, src)
		updDstQueries[i] = fmt.Sprintf(`UPDATE w12_bench_rows SET val = val + %d WHERE id = %d`, amt, dst)
	}

	onCols := func([]string) error { return nil }
	onRow := func([]query.Value) error { return nil }

	// Warmup one full tx.
	if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
		b.Fatalf("warmup BeginTx: %v", err)
	}
	if _, err := sess.QueryDirect(ctx, selQueries[0], nil, nil, onCols, onRow); err != nil {
		b.Fatalf("warmup SELECT: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, updSrcQueries[0], nil, nil); err != nil {
		b.Fatalf("warmup UPDATE src: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, updDstQueries[0], nil, nil); err != nil {
		b.Fatalf("warmup UPDATE dst: %v", err)
	}
	if err := sess.Commit(); err != nil {
		b.Fatalf("warmup Commit: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i & (ringSize - 1)
		if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		if _, err := sess.QueryDirect(ctx, selQueries[idx], nil, nil, onCols, onRow); err != nil {
			b.Fatalf("SELECT: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, updSrcQueries[idx], nil, nil); err != nil {
			b.Fatalf("UPDATE src: %v", err)
		}
		if _, err := sess.ExecDirect(ctx, updDstQueries[idx], nil, nil); err != nil {
			b.Fatalf("UPDATE dst: %v", err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}
