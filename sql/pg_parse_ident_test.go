package sql_test

import (
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	tdbsql "treedb.dev/sql"
)

func TestPGParseIdent_ValidAndSubscript(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	cases := []struct {
		query string
		want  string
	}{
		{`SELECT parse_ident('notes')::text`, `{notes}`},
		{`SELECT pg_catalog.parse_ident('Notes')::text`, `{notes}`},
		{`SELECT parse_ident('public.Notes')::text`, `{public,notes}`},
		{`SELECT pg_catalog.parse_ident('  public . Notes  ')::text`, `{public,notes}`},
		{`SELECT parse_ident('public."My""Table"')::text`, `{public,"My\"Table"}`},
		{`SELECT (parse_ident('  "Foo.Bar" . "Baz" '))[1]`, `Foo.Bar`},
		{`SELECT (parse_ident('  "Foo.Bar" . "Baz" '))[2]`, `Baz`},
		{`SELECT parse_ident('my_schema.table_1$x')::text`, `{my_schema,table_1$x}`},
		{`SELECT parse_ident('public.Notes', true)::text`, `{public,notes}`},
		{`SELECT parse_ident('public.Notes trailing', false)::text`, `{public,notes}`},
		{`SELECT parse_ident('public.Notes; drop table x', false)::text`, `{public,notes}`},
		{`SELECT parse_ident('"MixedCase" extra', false)::text`, `{MixedCase}`},
		{`SELECT parse_ident('"MixedCase"extra', false)::text`, `{MixedCase}`},
		{`SELECT parse_ident('foo"bar"', false)::text`, `{foo}`},
		{`SELECT parse_ident('foo-bar', false)::text`, `{foo}`},
		{`SELECT (parse_ident('public.Notes'))[1]`, `public`},
		{`SELECT (parse_ident('public.Notes'))[2]`, `notes`},
		{`SELECT (parse_ident('public."My""Table"'))[2]`, `My"Table`},
		{`SELECT (pg_catalog.parse_ident('public."Notes"'))[1]::pg_catalog.name`, `public`},
		{`SELECT (pg_catalog.parse_ident('public."Notes"'))[2]::pg_catalog.name`, `Notes`},
	}
	for _, tc := range cases {
		var got string
		if err := db.QueryRow(tc.query).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	var got string
	if err := db.QueryRow(`SELECT (pg_catalog.parse_ident($1))[1]::pg_catalog.name`, `public."My""Table"`).Scan(&got); err != nil || got != "public" {
		t.Fatalf("param subscript [1] = (%q, %v), want (public, nil)", got, err)
	}
	if err := db.QueryRow(`SELECT (pg_catalog.parse_ident($1))[2]::pg_catalog.name`, `public."My""Table"`).Scan(&got); err != nil || got != `My"Table` {
		t.Fatalf("param subscript [2] = (%q, %v), want (%q, nil)", got, err, `My"Table`)
	}
}

func TestPGParseIdent_NullAndArity(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	var ns stdsql.NullString
	for _, q := range []string{
		`SELECT parse_ident(NULL)`,
		`SELECT parse_ident('public.notes', NULL)`,
		`SELECT parse_ident(NULL, false)`,
		`SELECT pg_catalog.parse_ident(NULL)`,
	} {
		if err := db.QueryRow(q).Scan(&ns); err != nil || ns.Valid {
			t.Fatalf("%s = (%+v, %v), want (NULL, nil)", q, ns, err)
		}
	}

	for _, q := range []string{
		`SELECT parse_ident()`,
		`SELECT parse_ident('a', true, false)`,
		`SELECT pg_catalog.parse_ident()`,
	} {
		if err := db.QueryRow(q).Scan(&ns); err == nil {
			t.Fatalf("%s: expected arity error, got nil", q)
		}
	}

	if err := db.QueryRow(`SELECT parse_ident('a', 'invalid_bool')`).Scan(&ns); err == nil {
		t.Fatalf("expected error for invalid strict_mode boolean")
	} else {
		var stateErr *tdbsql.SQLStateError
		if !errors.As(err, &stateErr) {
			t.Fatalf("invalid_bool: expected *SQLStateError(22P02), got %T: %v", err, err)
		}
		if stateErr.Code != "22P02" {
			t.Fatalf("invalid_bool: SQLSTATE = %q, want 22P02 (err: %v)", stateErr.Code, err)
		}
	}
}

func TestPGParseIdent_InvalidParamErrors22023(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	badQueries := []string{
		`SELECT parse_ident('')`,
		`SELECT parse_ident('   ')`,
		`SELECT parse_ident('""')`,
		`SELECT parse_ident('"unterminated')`,
		`SELECT parse_ident('.foo')`,
		`SELECT parse_ident('foo.')`,
		`SELECT parse_ident('foo..bar')`,
		`SELECT parse_ident('foo bar')`,
		`SELECT parse_ident('foo bar', true)`,
		`SELECT parse_ident('foo.bar; drop table x')`,
		`SELECT parse_ident('"foo"bar')`,
		`SELECT parse_ident('"foo" bar', true)`,
		`SELECT parse_ident('foo"bar"', true)`,
		`SELECT parse_ident('foo-bar', true)`,
		`SELECT parse_ident('foo.', false)`,
		`SELECT parse_ident('.foo', false)`,
		`SELECT parse_ident('foo..bar', false)`,
		`SELECT parse_ident('', false)`,
		`SELECT parse_ident('""', false)`,
		`SELECT parse_ident('"unterminated', false)`,
	}
	for _, q := range badQueries {
		var ns stdsql.NullString
		err := db.QueryRow(q).Scan(&ns)
		if err == nil {
			t.Fatalf("%s: expected SQLSTATE 22023 error, got nil", q)
		}
		var stateErr *tdbsql.SQLStateError
		if !errors.As(err, &stateErr) {
			t.Fatalf("%s: expected *SQLStateError(22023), got %T: %v", q, err, err)
		}
		if stateErr.Code != "22023" {
			t.Fatalf("%s: SQLSTATE = %q, want 22023 (err: %v)", q, stateErr.Code, err)
		}
	}
}

func TestPGParseIdent_MaxPartsLimit54000(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	parts := make([]string, 1025)
	for i := range parts {
		parts[i] = "a"
	}
	tooMany := strings.Join(parts, ".")

	var ns stdsql.NullString
	err := db.QueryRow(`SELECT parse_ident($1)`, tooMany).Scan(&ns)
	if err == nil {
		t.Fatalf("expected SQLSTATE 54000 error for 1025 components, got nil")
	}
	var stateErr *tdbsql.SQLStateError
	if !errors.As(err, &stateErr) {
		t.Fatalf("expected *SQLStateError(54000), got %T: %v", err, err)
	}
	if stateErr.Code != "54000" {
		t.Fatalf("SQLSTATE = %q, want 54000 (err: %v)", stateErr.Code, err)
	}
}
