package sql_test

import (
	"context"
	"reflect"
	"testing"

	tdbsql "treedb.dev/sql"
)

func TestPGPopulateViewCreatorPathAndCatalogFields(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	// SET and the statements observing it must share the same session.
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range []string{
		`CREATE SCHEMA tenant`,
		`CREATE TABLE shape (n INTEGER)`,
		`CREATE TABLE tenant.shape (other TEXT)`,
		`CREATE VIEW alias_v AS SELECT d.X FROM (SELECT n AS X FROM jsonb_populate_record(NULL::shape, '{"n":7}')) d`,
		`CREATE VIEW scalar_pop AS SELECT (SELECT n FROM jsonb_populate_record(NULL::shape, '{"n":7}')) AS n`,
		`CREATE VIEW wrapped_pop AS SELECT COALESCE((SELECT n FROM json_populate_record(NULL::shape, '{"n":8}')), 0) AS n`,
		`CREATE TABLE case_shape ("A" INTEGER, "a" TEXT)`,
		`CREATE VIEW quote_pop AS SELECT p."a" AS lower_field, p."A" AS upper_field, p.A AS folded_field
		  FROM jsonb_populate_record(NULL::case_shape, '{"A":1,"a":"x"}') p`,
		`SET search_path TO tenant, public`,
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	for _, tc := range []struct {
		sql  string
		want []string
	}{
		{`SELECT data_type FROM information_schema.columns WHERE table_schema='public' AND table_name='alias_v'`, []string{"integer"}},
		{`SELECT * FROM alias_v`, []string{"7"}},
		{`SELECT n FROM scalar_pop`, []string{"7"}},
		{`SELECT n FROM wrapped_pop`, []string{"8"}},
		{`SELECT column_name,data_type FROM information_schema.columns
		  WHERE table_schema='public' AND table_name='quote_pop' ORDER BY ordinal_position`,
			[]string{"lower_field|text", "upper_field|integer", "folded_field|text"}},
	} {
		if _, got := w5PrepRows(t, conn, tc.sql); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.sql, got, tc.want)
		}
	}
}

func TestPGPopulateJSONPathArgumentSearchPath(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	// SET and the statements observing it must share the same session.
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, stmt := range []string{
		`CREATE SCHEMA tenant`,
		`CREATE SCHEMA fixtures`,
		`CREATE TABLE path_shape (other TEXT)`,
		`CREATE TABLE tenant.path_shape (n INTEGER)`,
		`CREATE TABLE path_src (id BIGINT PRIMARY KEY, doc JSONB)`,
		`CREATE TABLE tenant.path_src (id BIGINT PRIMARY KEY, doc JSONB)`,
		`CREATE TABLE fixtures.path_src (id BIGINT PRIMARY KEY, doc JSONB)`,
		`INSERT INTO path_src VALUES (1, '{"payload":{"n":11},"base":111}')`,
		`INSERT INTO tenant.path_src VALUES (1, '{"payload":{"n":22},"base":222}')`,
		`INSERT INTO fixtures.path_src VALUES (1, '{"payload":{"n":33},"base":333}')`,
		`SET search_path TO tenant, public`,
	} {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	const doc = `SELECT n FROM jsonb_populate_record(NULL::path_shape, (SELECT doc FROM path_src)->'payload')`
	const base = `SELECT n FROM jsonb_populate_record(ROW(((SELECT doc FROM path_src)->>'base')::INTEGER)::path_shape, '{}')`
	const ctes = `WITH path_src AS (SELECT doc FROM fixtures.path_src), path_shape AS (SELECT 'unused' AS other) `
	for _, tc := range []struct{ sql, want string }{
		{doc, "22"},
		{base, "222"},
		{ctes + doc, "33"},
		{ctes + base, "333"},
	} {
		if _, got := w5PrepRows(t, conn, tc.sql); !reflect.DeepEqual(got, []string{tc.want}) {
			t.Errorf("%s: got %v, want %s", tc.sql, got, tc.want)
		}
	}
}
