package sql_test

import (
	stdsql "database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestPGPopulateRecord(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	for _, statement := range []string{
		`CREATE TABLE populate_shape (id BIGINT PRIMARY KEY, n INT, label TEXT)`,
		`CREATE TABLE populate_src (id BIGINT PRIMARY KEY, doc JSONB)`,
		`CREATE TABLE populate_empty (id BIGINT PRIMARY KEY, doc JSONB)`,
		`CREATE TABLE populate_json (j JSON, k JSONB, jarr JSON[])`,
		`CREATE TABLE populate_json_src (id BIGINT PRIMARY KEY, doc JSONB)`,
		`INSERT INTO populate_json_src VALUES (1, '{"j":{"a":1},"k":{"b":2}}')`,
		`CREATE TABLE "MixedShape" ("TextField" TEXT)`,
		`CREATE TABLE "int" (id BIGINT PRIMARY KEY)`,
		`INSERT INTO populate_src VALUES (1, '{"n":7}'), (2, '[{"n":8},{}]'), (3, NULL)`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{`SELECT n, label FROM jsonb_populate_record(NULL::populate_shape, '{"n":7}')`, []string{"7", "<NULL>"}},
		{`SELECT * FROM json_populate_record(ROW(3, 8, 'base')::public.populate_shape, '{"n":null,"unknown":12}')`, []string{"3", "<NULL>", "base"}},
		{`SELECT * FROM json_populate_record(ROW(3, 8, 'base')::populate_shape, NULL)`, []string{"3", "8", "base"}},
		{`SELECT * FROM jsonb_populate_record(NULL::populate_shape, NULL)`, []string{"<NULL>", "<NULL>", "<NULL>"}},
		{`SELECT * FROM json_populate_recordset(NULL::populate_shape, NULL)`, nil},
		{`SELECT * FROM jsonb_populate_recordset(NULL::populate_shape, '[]')`, nil},
		{`SELECT r.label, r.i, r.j, r.ord FROM json_populate_recordset(ROW(3, 8, 'base')::populate_shape, '[{"n":4},{"n":null,"label":"new"},{}]') WITH ORDINALITY AS r(i,j,label,ord)`, []string{"base", "3", "4", "1", "new", "3", "<NULL>", "2", "base", "3", "8", "3"}},
		{`SELECT "TextField" FROM json_populate_record(CAST(NULL AS "MixedShape"), '{"textField":"wrong","TextField":"ok"}')`, []string{"ok"}},
		{`SELECT id FROM json_populate_record(NULL::"int", '{"id":17}')`, []string{"17"}},
		{`SELECT id FROM json_populate_record(NULL::public.int, '{"id":19}')`, []string{"19"}},
		{`SELECT s.id, r.id, r.n FROM populate_src s CROSS JOIN LATERAL jsonb_populate_record(ROW(s.id, 8, NULL)::populate_shape, '{}') r ORDER BY s.id`, []string{"1", "1", "8", "2", "2", "8", "3", "3", "8"}},
		{`SELECT s.id, r.n FROM populate_src s LEFT JOIN LATERAL jsonb_populate_recordset(NULL::populate_shape, CASE WHEN s.id = 2 THEN s.doc END) r ON true ORDER BY s.id, r.n`, []string{"1", "<NULL>", "2", "8", "2", "<NULL>", "3", "<NULL>"}},
		{`SELECT p.* FROM populate_empty e CROSS JOIN LATERAL json_populate_record(NULL::populate_shape, e.doc) AS p`, nil},
		{`SELECT p.* FROM populate_empty e CROSS JOIN LATERAL json_populate_record(NULL::populate_shape, (SELECT e.doc)) AS p`, nil},
		{`SELECT j, k FROM jsonb_populate_record(ROW('{"a":1}','"scalar"',NULL)::populate_json, '{}')`, []string{`{"a":1}`, `"scalar"`}},
		{`SELECT r.k || r.k FROM populate_json_src s CROSS JOIN LATERAL jsonb_populate_record(NULL::populate_json, s.doc) AS r`, []string{`{"b":2}`}},
	} {
		if got := pgTableFuncsW6Strings(t, db, tc.sql); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}
	nestedSQL := `SELECT p.* FROM populate_empty e CROSS JOIN LATERAL (
		SELECT * FROM jsonb_populate_record(NULL::populate_shape, '{}') WITH ORDINALITY AS r(k)
		WHERE e.id = 1
	) p`
	nested, err := db.Query(nestedSQL)
	if err != nil {
		t.Fatal(err)
	}
	columns, err := nested.Columns()
	if err != nil || !reflect.DeepEqual(columns, []string{"k", "n", "label", "ordinality"}) || nested.Next() {
		t.Fatalf("empty LATERAL result columns %v, error %v", columns, err)
	}
	if err := nested.Close(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ sql, state string }{
		{`SELECT * FROM jsonb_populate_record(NULL::populate_shape, 'null')`, "22023"},
		{`SELECT * FROM json_populate_recordset(NULL::populate_shape, '{}')`, "22023"},
		{`SELECT * FROM jsonb_populate_recordset(NULL::populate_shape, '[{},7]')`, "22023"},
		{`SELECT * FROM json_populate_record(NULL::populate_shape, '{')`, "22P02"},
		{`SELECT * FROM jsonb_populate_record(NULL::populate_shape, '{"n":"no"}')`, "22P02"},
		{`SELECT * FROM jsonb_populate_record(NULL::populate_shape, '{"n":2147483648}')`, "22003"},
		{`SELECT * FROM populate_empty s CROSS JOIN LATERAL jsonb_populate_record(NULL::populate_shape, CASE WHEN s.id = 1 THEN (SELECT missing_col) ELSE '{}' END) r`, "42703"},
		{`SELECT * FROM json_populate_record(NULL::missing_type, '{}')`, "42704"},
		{`SELECT * FROM json_populate_record(NULL::missing_type[], '{}')`, "42704"},
		{`SELECT * FROM json_populate_record(NULL::missing_type(4), '{}')`, "42704"},
		{`SELECT * FROM json_populate_record(NULL::populate_shape[], '{}')`, "42804"},
		{`SELECT * FROM json_populate_record(NULL::populate_shape(4), '{}')`, "42601"},
		{`SELECT * FROM jsonb_populate_record(NULL, '{}')`, "42804"},
		{`SELECT * FROM jsonb_populate_record(7::int, '{}')`, "42804"},
		{`SELECT * FROM jsonb_populate_record(ROW(1,2)::populate_shape, '{}')`, "42846"},
		{`SELECT * FROM populate_empty s CROSS JOIN LATERAL jsonb_populate_record(ROW(s.id)::populate_shape, s.doc) r`, "42846"},
		{`SELECT * FROM jsonb_populate_record(ROW('bad',NULL,NULL)::populate_json, '{}')`, "22P02"},
		{`SELECT * FROM jsonb_populate_record(ROW(NULL,'bad',NULL)::populate_json, '{}')`, "22P02"},
		{`SELECT * FROM jsonb_populate_record(ROW(NULL,NULL,ARRAY['bad'])::populate_json, '{}')`, "22P02"},
	} {
		rows, err := db.Query(tc.sql)
		if err == nil {
			_ = rows.Close()
		}
		var state interface{ SQLState() string }
		if !errors.As(err, &state) || state.SQLState() != tc.state {
			t.Fatalf("%s: got %v, want SQLSTATE %s", tc.sql, err, tc.state)
		}
	}
	for _, q := range []string{
		`SELECT * FROM populate_src s CROSS JOIN jsonb_populate_record(NULL::populate_shape, s.doc) r`,
		`SELECT * FROM populate_src s CROSS JOIN LATERAL jsonb_populate_record(NULL::populate_shape, missing.doc) r`,
		`SELECT * FROM populate_empty s CROSS JOIN LATERAL jsonb_populate_record(ROW(s.id,missing.n,NULL)::populate_shape, s.doc) r`,
	} {
		pgTableFuncsW6AssertUnsupported(t, db, q)
	}

	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(512))
	defer tightDB.Close()
	body := "[" + strings.Repeat(`{"n":7},`, 100) + "{}]"
	rows, err := tightDB.Query(`SELECT * FROM jsonb_populate_recordset(ROW(3, 8, 'base')::populate_shape, $1)`, body)
	if err == nil {
		_ = rows.Close()
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected bounded recordset expansion, got %v", err)
	}
}

func TestPGPopulateRecordDeclaredTypeAfterReopen(t *testing.T) {
	dir := t.TempDir()
	open := func() *stdsql.DB {
		t.Helper()
		db, err := stdsql.Open("treedb", dir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	db := open()
	for _, statement := range []string{
		`CREATE TABLE UpperShape (id BIGINT PRIMARY KEY, val BIGINT, Amount INT, "Exact" TEXT, d DATE, v VARCHAR(2), retired VARCHAR(2), c CHAR(2), ts TIMESTAMP, changing TEXT)`,
		`ALTER TABLE UpperShape ALTER COLUMN val TYPE SMALLINT, ALTER COLUMN retired TYPE TEXT, ALTER COLUMN changing TYPE CHAR(3)`,
		`ALTER TABLE UpperShape ADD COLUMN Score INTEGER`,
		`ALTER TABLE UpperShape ADD COLUMN tz TIMESTAMP WITH TIME ZONE`,
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`ALTER TABLE UpperShape ADD COLUMN TxScore INTEGER`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`ALTER TABLE UpperShape ALTER COLUMN v TYPE VARCHAR(3)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE typed_like (LIKE UpperShape)`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	for _, name := range []string{"UpperShape", "typed_like"} {
		query := `SELECT amount, "Exact", d, v, retired, score, txscore, c, ts, tz, changing FROM jsonb_populate_record(NULL::` + name + `, $1)`
		doc := `{"amount":1,"Amount":99,"Exact":"ok","exact":"wrong","d":"2026-12-15","v":"abc","retired":"long","score":2,"txscore":3,"c":"ab","ts":"2026-12-15T01:02:03","tz":"2026-12-15T01:02:03+01:00","changing":"abc"}`
		got := pgTableFuncsW6Strings(t, db, query, doc)
		if want := []string{"1", "ok", "2026-12-15", "abc", "long", "2", "3", "ab", "2026-12-15T01:02:03", "2026-12-15T01:02:03+01:00", "abc"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
		for _, tc := range []struct{ doc, state string }{
			{`{"val":32768}`, "22003"},
			{`{"score":2147483648}`, "22003"},
			{`{"txscore":2147483648}`, "22003"},
			{`{"d":"not-a-date"}`, "22007"},
			{`{"v":"abcd"}`, "22001"},
			{`{"c":"abc"}`, "22001"},
			{`{"changing":"abcd"}`, "22001"},
			{`{"ts":"not-a-timestamp"}`, "22007"},
			{`{"tz":"not-a-timestamp"}`, "22007"},
		} {
			rows, err := db.Query(query, tc.doc)
			if err == nil {
				_ = rows.Close()
			}
			var state interface{ SQLState() string }
			if !errors.As(err, &state) || state.SQLState() != tc.state {
				t.Fatalf("for %s %s expected SQLSTATE %s, got %v", name, tc.doc, tc.state, err)
			}
		}
	}
}

func TestPGPopulateRecordLegacyRowSchema(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	_, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "legacy_shape",
		Options: collections.CollectionOptions{
			Engine: collections.EngineRow,
			RowSchema: &collections.RowSchema{Columns: []collections.RowColumnDef{
				{Name: "n", Type: collections.RowColInt64, Nullable: true},
				{Name: "LegacyName", Type: collections.RowColString, Nullable: true},
			}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	got := pgTableFuncsW6Strings(t, db, `SELECT n, "LegacyName" FROM jsonb_populate_record(NULL::legacy_shape, '{"n":2147483648,"LegacyName":"old","legacyname":"ignored"}')`)
	if want := []string{"2147483648", "old"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestPGPopulateRecordReviewFoldedFields(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	for _, ddl := range []string{
		`CREATE TABLE folded_fields (Amount INTEGER, "AMOUNT" TEXT)`,
		`CREATE TABLE before_fill (id BIGINT PRIMARY KEY, doc JSONB)`,
		`CREATE TABLE payload_shape (Payload JSONB)`,
		`INSERT INTO before_fill VALUES (1, '{"amount":7,"AMOUNT":"exact"}')`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for _, stmt := range []string{
		`SELECT Amount, "AMOUNT" FROM json_populate_record(NULL::folded_fields, '{"amount":7,"AMOUNT":"exact"}')`,
		`SELECT F.* FROM json_populate_record(NULL::folded_fields, '{"amount":7,"AMOUNT":"exact"}') AS F`,
		`SELECT r.Amount, r."AMOUNT" FROM jsonb_populate_record(NULL::payload_shape, '{"payload":{"amount":7,"AMOUNT":"exact"}}') AS F CROSS JOIN LATERAL jsonb_populate_record(NULL::folded_fields, F.Payload) AS r`,
		`SELECT F.NewName, F."AMOUNT" FROM json_populate_record(NULL::folded_fields, '{"amount":7,"AMOUNT":"exact"}') AS F(NewName)`,
		`SELECT F.Amount, F."AMOUNT" FROM json_populate_record(NULL::folded_fields, '{"amount":7,"AMOUNT":"exact"}') AS F`,
		`SELECT r.Amount, r."AMOUNT" FROM before_fill s CROSS JOIN LATERAL jsonb_populate_record(NULL::folded_fields, s.doc) AS r`,
	} {
		if got := pgTableFuncsW6Strings(t, db, stmt); !reflect.DeepEqual(got, []string{"7", "exact"}) {
			t.Errorf("%s: got %v, want [7 exact]", stmt, got)
		}
	}
}

func TestPGPopulateRecordReviewArrayDeclarations(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE typed_array_fields (d DATE[], v VARCHAR(2) ARRAY)`); err != nil {
		t.Fatal(err)
	}
	stmt := `SELECT d, v FROM jsonb_populate_record(NULL::typed_array_fields, '{"d":[["2026-12-15",null]],"v":["ok"]}')`
	if got := pgTableFuncsW6Strings(t, db, stmt); !reflect.DeepEqual(got, []string{"{{2026-12-15,NULL}}", "{ok}"}) {
		t.Errorf("%s: got %v", stmt, got)
	}
	for _, tc := range []struct{ stmt, state string }{
		{`SELECT d FROM json_populate_record(NULL::typed_array_fields, '{"d":[["oops"]]}')`, "22007"},
		{`SELECT d FROM json_populate_record(NULL::typed_array_fields, '{"d":"{oops}"}')`, "22007"},
		{`SELECT d FROM json_populate_record(ROW(ARRAY['oops'], NULL)::typed_array_fields, '{}')`, "22007"},
		{`SELECT v FROM jsonb_populate_record(NULL::typed_array_fields, '{"v":["long"]}')`, "22001"},
	} {
		rows, err := db.Query(tc.stmt)
		if err == nil {
			_ = rows.Close()
		}
		var state interface{ SQLState() string }
		if !errors.As(err, &state) || state.SQLState() != tc.state {
			t.Errorf("%s: got %v, want SQLSTATE %s", tc.stmt, err, tc.state)
		}
	}
	stmt = `SELECT v FROM jsonb_populate_record(ROW(NULL, ARRAY['long'])::typed_array_fields, '{}')`
	if got := pgTableFuncsW6Strings(t, db, stmt); !reflect.DeepEqual(got, []string{"{lo}"}) {
		t.Errorf("%s: got %v, want [{lo}]", stmt, got)
	}
}

func TestPGPopulateRecordReviewStagedSchema(t *testing.T) {
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, ddl := range []string{
		`CREATE SCHEMA tenant`,
		`CREATE TABLE shadow (fallback TEXT)`,
		`CREATE TABLE existing (id INTEGER)`,
		`CREATE TABLE lateral_src (id BIGINT PRIMARY KEY, doc JSONB)`,
		`INSERT INTO lateral_src VALUES (1, '{"x":12}')`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(stmt string) {
		t.Helper()
		if _, err := tx.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	assertRow := func(stmt string, columns []string, want int) {
		t.Helper()
		rows, err := tx.Query(stmt)
		if err != nil {
			t.Errorf("%s: %v", stmt, err)
			return
		}
		defer rows.Close()
		gotCols, err := rows.Columns()
		if err != nil || !reflect.DeepEqual(gotCols, columns) {
			t.Errorf("%s: got columns %v and error %v, want %v", stmt, gotCols, err, columns)
			return
		}
		if !rows.Next() {
			t.Errorf("%s: missing row: %v", stmt, rows.Err())
			return
		}
		var got int
		if err := rows.Scan(&got); err != nil || got != want {
			t.Errorf("%s: got %d and error %v, want %d", stmt, got, err, want)
		}
	}
	exec(`CREATE TABLE staged (n INTEGER)`)
	assertRow(`SELECT * FROM json_populate_record(NULL::staged, '{"n":9}')`, []string{"n"}, 9)
	exec(`ALTER TABLE existing ADD COLUMN x INTEGER`)
	assertRow(`SELECT r.x AS x FROM lateral_src s CROSS JOIN LATERAL jsonb_populate_record(NULL::public.existing, s.doc) AS r`, []string{"x"}, 12)
	exec(`CREATE TABLE tenant.shadow (y INTEGER)`)
	exec(`SET LOCAL search_path TO tenant, public`)
	assertRow(`SELECT * FROM json_populate_record(NULL::shadow, '{"y":13}')`, []string{"y"}, 13)
	exec(`SAVEPOINT before_drop`)
	exec(`DROP TABLE public.existing`)
	rows, err := tx.Query(`SELECT * FROM json_populate_record(NULL::public.existing, '{}')`)
	if err == nil {
		_ = rows.Close()
	}
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != "42704" {
		t.Errorf("dropped row type resolved with %v, want 42704", err)
	}
	exec(`ROLLBACK TO SAVEPOINT before_drop`)
	assertRow(`SELECT r.x AS x FROM public.lateral_src s CROSS JOIN LATERAL jsonb_populate_record(NULL::public.existing, s.doc) AS r`, []string{"x"}, 12)
	exec(`SAVEPOINT before_empty_path`)
	exec(`SET LOCAL search_path TO ''`)
	assertRow(`SELECT * FROM json_populate_record(NULL::public.staged, '{"n":9}')`, []string{"n"}, 9)
	rows, err = tx.Query(`SELECT * FROM json_populate_record(NULL::staged, '{}')`)
	if err == nil {
		_ = rows.Close()
	}
	if !errors.As(err, &state) || state.SQLState() != "42704" {
		t.Errorf("unqualified row type resolved on empty search_path with %v, want 42704", err)
	}
	exec(`ROLLBACK TO SAVEPOINT before_empty_path`)
}
