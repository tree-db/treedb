package sql_test

import (
	stdsql "database/sql"
	"errors"
	"testing"

	tdbsql "treedb.dev/sql"
)

func assertRegRoleSQLState(t *testing.T, err error, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error with SQLSTATE %s, got nil", wantCode)
	}
	var stateErr *tdbsql.SQLStateError
	if !errors.As(err, &stateErr) {
		t.Fatalf("expected *SQLStateError with code %s, got %T: %v", wantCode, err, err)
	}
	if stateErr.Code != wantCode {
		t.Fatalf("SQLSTATE = %q, want %q (err: %v)", stateErr.Code, wantCode, err)
	}
}

func TestPGRegRoleBuiltinAndCast(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	for _, q := range []string{
		`SELECT to_regrole('postgres')`,
		`SELECT pg_catalog.to_regrole('postgres')`,
		`SELECT PG_CATALOG.To_RegRole('POSTGRES')`,
		`SELECT to_regrole('"postgres"')`,
		`SELECT to_regrole('  postgres  ')`,
	} {
		var got stdsql.NullInt64
		if err := db.QueryRow(q).Scan(&got); err != nil || !got.Valid || got.Int64 != 10 {
			t.Fatalf("%s = (%+v, %v), want (10, nil)", q, got, err)
		}
	}

	for _, q := range []string{
		`SELECT to_regrole(quote_ident(current_user))::oid::text`,
		`SELECT pg_catalog.to_regrole(quote_ident(current_user))::oid::text`,
	} {
		var got stdsql.NullString
		if err := db.QueryRow(q).Scan(&got); err != nil || !got.Valid || got.String != "10" {
			t.Fatalf("%s = (%+v, %v), want (\"10\", nil)", q, got, err)
		}
	}

	var gotNull stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole(NULL)`).Scan(&gotNull); err != nil || gotNull.Valid {
		t.Fatalf("to_regrole(NULL) = (%+v, %v), want (NULL, nil)", gotNull, err)
	}
	if err := db.QueryRow(`SELECT pg_catalog.to_regrole(NULL)`).Scan(&gotNull); err != nil || gotNull.Valid {
		t.Fatalf("pg_catalog.to_regrole(NULL) = (%+v, %v), want (NULL, nil)", gotNull, err)
	}
	for _, q := range []string{
		`SELECT to_regrole('no_such_role')`,
		`SELECT to_regrole('')`,
		`SELECT to_regrole('   ')`,
		`SELECT to_regrole('""')`,
		`SELECT to_regrole('"unclosed')`,
	} {
		if err := db.QueryRow(q).Scan(&gotNull); err != nil || gotNull.Valid {
			t.Fatalf("%s = (%+v, %v), want (NULL, nil)", q, gotNull, err)
		}
	}
}

func TestPGRegRoleLifecycleAndQuoting(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	var oid stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice')`).Scan(&oid); err != nil || oid.Valid {
		t.Fatalf("before CREATE ROLE alice: got (%+v, %v), want (NULL, nil)", oid, err)
	}

	if _, err := db.Exec(`CREATE ROLE alice`); err != nil {
		t.Fatalf("CREATE ROLE alice: %v", err)
	}
	if err := db.QueryRow(`SELECT to_regrole('alice')`).Scan(&oid); err != nil || !oid.Valid || oid.Int64 <= 0 {
		t.Fatalf("after CREATE ROLE alice: got (%+v, %v), want positive OID", oid, err)
	}
	aliceOID := oid.Int64
	if err := db.QueryRow(`SELECT pg_catalog.to_regrole('ALICE')`).Scan(&oid); err != nil || !oid.Valid || oid.Int64 != aliceOID {
		t.Fatalf("to_regrole('ALICE') = (%+v, %v), want (%d, nil)", oid, err, aliceOID)
	}

	if _, err := db.Exec(`CREATE ROLE "MyRole"`); err != nil {
		t.Fatalf("CREATE ROLE \"MyRole\": %v", err)
	}
	if err := db.QueryRow(`SELECT to_regrole('MyRole')`).Scan(&oid); err != nil || oid.Valid {
		t.Fatalf("unquoted MyRole should not match quoted \"MyRole\": got (%+v, %v)", oid, err)
	}
	if err := db.QueryRow(`SELECT to_regrole('"MyRole"')`).Scan(&oid); err != nil || !oid.Valid || oid.Int64 <= 0 {
		t.Fatalf("quoted \"MyRole\" = (%+v, %v), want positive OID", oid, err)
	}

	if _, err := db.Exec(`CREATE ROLE "a""b"`); err != nil {
		t.Fatalf("CREATE ROLE \"a\"\"b\": %v", err)
	}
	if err := db.QueryRow(`SELECT to_regrole('"a""b"')`).Scan(&oid); err != nil || !oid.Valid || oid.Int64 <= 0 {
		t.Fatalf("quoted \"a\"\"b\" = (%+v, %v), want positive OID", oid, err)
	}

	if _, err := db.Exec(`DROP ROLE alice`); err != nil {
		t.Fatalf("DROP ROLE alice: %v", err)
	}
	if err := db.QueryRow(`SELECT to_regrole('alice')`).Scan(&oid); err != nil || oid.Valid {
		t.Fatalf("after DROP ROLE alice: got (%+v, %v), want (NULL, nil)", oid, err)
	}
}

func TestPGRegRoleErrors(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	var oid stdsql.NullInt64
	for _, q := range []string{
		`SELECT to_regrole()`,
		`SELECT to_regrole('a', 'b')`,
		`SELECT pg_catalog.to_regrole()`,
		`SELECT pg_catalog.to_regrole('a', 'b')`,
	} {
		err := db.QueryRow(q).Scan(&oid)
		assertRegRoleSQLState(t, err, "42883")
	}

	if err := db.QueryRow(`SELECT to_regrole(123)`).Scan(&oid); err == nil {
		t.Fatalf("expected error for non-text argument to to_regrole")
	}
}
