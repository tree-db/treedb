package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"sync"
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

func TestPGRegRoleUniqueOIDAndRename(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	for _, name := range []string{"role_359298", "role_360416"} {
		if _, err := db.Exec(`CREATE ROLE ` + name); err != nil {
			t.Fatalf("CREATE ROLE %s: %v", name, err)
		}
	}
	var oidA, oidB stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('role_359298')`).Scan(&oidA); err != nil || !oidA.Valid || oidA.Int64 <= 0 {
		t.Fatalf("to_regrole('role_359298') = (%+v, %v), want positive OID", oidA, err)
	}
	if err := db.QueryRow(`SELECT to_regrole('role_360416')`).Scan(&oidB); err != nil || !oidB.Valid || oidB.Int64 <= 0 {
		t.Fatalf("to_regrole('role_360416') = (%+v, %v), want positive OID", oidB, err)
	}
	if oidA.Int64 == oidB.Int64 {
		t.Fatalf("expected distinct OIDs for role_359298 and role_360416, both got %d", oidA.Int64)
	}

	if _, err := db.Exec(`CREATE ROLE old_r`); err != nil {
		t.Fatalf("CREATE ROLE old_r: %v", err)
	}
	var oldOID, renamedOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('old_r')`).Scan(&oldOID); err != nil || !oldOID.Valid || oldOID.Int64 <= 0 {
		t.Fatalf("to_regrole('old_r') = (%+v, %v), want positive OID", oldOID, err)
	}
	if _, err := db.Exec(`ALTER ROLE old_r RENAME TO new_r`); err != nil {
		t.Fatalf("ALTER ROLE old_r RENAME TO new_r: %v", err)
	}
	var goneOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('old_r')`).Scan(&goneOID); err != nil || goneOID.Valid {
		t.Fatalf("old_r after rename = (%+v, %v), want (NULL, nil)", goneOID, err)
	}
	if err := db.QueryRow(`SELECT to_regrole('new_r')`).Scan(&renamedOID); err != nil || !renamedOID.Valid || renamedOID.Int64 != oldOID.Int64 {
		t.Fatalf("new_r after rename = (%+v, %v), want (%d, nil)", renamedOID, err, oldOID.Int64)
	}

	_, err := db.Exec(`CREATE ROLE postgres`)
	assertRegRoleSQLState(t, err, "42710")

	if _, err := db.Exec(`CREATE ROLE alice_r`); err != nil {
		t.Fatalf("CREATE ROLE alice_r: %v", err)
	}
	var aliceOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_r')`).Scan(&aliceOID); err != nil || !aliceOID.Valid || aliceOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_r') = (%+v, %v), want positive OID", aliceOID, err)
	}
	_, err = db.Exec(`ALTER ROLE alice_r RENAME TO postgres`)
	assertRegRoleSQLState(t, err, "42710")

	var pgOID, aliceAfter stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('postgres')`).Scan(&pgOID); err != nil || !pgOID.Valid || pgOID.Int64 != 10 {
		t.Fatalf("to_regrole('postgres') = (%+v, %v), want (10, nil)", pgOID, err)
	}
	if err := db.QueryRow(`SELECT to_regrole('alice_r')`).Scan(&aliceAfter); err != nil || !aliceAfter.Valid || aliceAfter.Int64 != aliceOID.Int64 {
		t.Fatalf("to_regrole('alice_r') after rejected rename = (%+v, %v), want (%d, nil)", aliceAfter, err, aliceOID.Int64)
	}
}

func TestPGRegRoleUnquotedValidation(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	for _, name := range []string{`"a b"`, `"a.b"`} {
		if _, err := db.Exec(`CREATE ROLE ` + name); err != nil {
			t.Fatalf("CREATE ROLE %s: %v", name, err)
		}
	}

	var oid stdsql.NullInt64
	for _, bad := range []string{`a b`, `a.b`} {
		if err := db.QueryRow(`SELECT to_regrole($1)`, bad).Scan(&oid); err != nil || oid.Valid {
			t.Fatalf("unquoted to_regrole(%q) = (%+v, %v), want (NULL, nil)", bad, oid, err)
		}
	}
	for _, good := range []string{`"a b"`, `"a.b"`} {
		if err := db.QueryRow(`SELECT to_regrole($1)`, good).Scan(&oid); err != nil || !oid.Valid || oid.Int64 <= 0 {
			t.Fatalf("quoted to_regrole(%q) = (%+v, %v), want positive OID", good, oid, err)
		}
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

	if _, err := db.Exec(`CREATE TABLE t_gen_regrole (id INT PRIMARY KEY, r OID GENERATED ALWAYS AS (to_regrole('alice')) STORED)`); err == nil {
		t.Fatalf("expected generated column using to_regrole to be rejected as non-immutable")
	}
	if _, err := db.Exec(`CREATE TABLE t_gen_regrole_qual (id INT PRIMARY KEY, r OID GENERATED ALWAYS AS (pg_catalog.to_regrole('alice')) STORED)`); err == nil {
		t.Fatalf("expected generated column using pg_catalog.to_regrole to be rejected as non-immutable")
	}

	if _, err := db.Exec(`CREATE TABLE t_def_regrole (id INT PRIMARY KEY, r OID DEFAULT to_regrole('postgres'))`); err != nil {
		t.Fatalf("CREATE TABLE with DEFAULT to_regrole('postgres'): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_def_regrole (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into t_def_regrole: %v", err)
	}
	if err := db.QueryRow(`SELECT r FROM t_def_regrole WHERE id = 1`).Scan(&oid); err != nil || !oid.Valid || oid.Int64 != 10 {
		t.Fatalf("t_def_regrole.r = (%+v, %v), want (10, nil)", oid, err)
	}
	for _, bad := range []string{
		`CREATE TABLE t_def_bad_int (id INT PRIMARY KEY, v BIGINT DEFAULT to_regrole(123))`,
		`CREATE TABLE t_def_bad_int_qual (id INT PRIMARY KEY, v BIGINT DEFAULT pg_catalog.to_regrole(123))`,
		`CREATE TABLE t_def_bad_bool (id INT PRIMARY KEY, v BIGINT DEFAULT to_regrole(true))`,
		`CREATE TABLE t_def_bad_len (id INT PRIMARY KEY, v BIGINT DEFAULT to_regrole(length('abc')))`,
		`CREATE TABLE t_def_bad_abs (id INT PRIMARY KEY, v BIGINT DEFAULT to_regrole(abs(1)))`,
		`CREATE TABLE t_def_bad_abs_rand (id INT PRIMARY KEY, v BIGINT DEFAULT to_regrole(abs(random())))`,
		`CREATE TABLE t_def_bad_cast (id INT PRIMARY KEY, v BIGINT DEFAULT to_regrole(123)::bigint)`,
	} {
		if _, err := db.Exec(bad); err == nil {
			t.Fatalf("expected invalid DEFAULT to be rejected: %s", bad)
		}
	}
	if _, err := db.Exec(`CREATE TABLE t_def_lower_regrole (id INT PRIMARY KEY, r OID DEFAULT to_regrole(lower('POSTGRES')))`); err != nil {
		t.Fatalf("CREATE TABLE with DEFAULT to_regrole(lower('POSTGRES')): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_def_lower_regrole (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into t_def_lower_regrole: %v", err)
	}
	if err := db.QueryRow(`SELECT r FROM t_def_lower_regrole WHERE id = 1`).Scan(&oid); err != nil || !oid.Valid || oid.Int64 != 10 {
		t.Fatalf("t_def_lower_regrole.r = (%+v, %v), want (10, nil)", oid, err)
	}
	if _, err := db.Exec(`CREATE TABLE t_def_text_funcs (id INT PRIMARY KEY, r1 OID DEFAULT to_regrole(quote_ident(current_user)), r2 OID DEFAULT to_regrole(lower(current_user)))`); err != nil {
		t.Fatalf("CREATE TABLE with DEFAULT to_regrole(quote_ident/lower(current_user)): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_def_text_funcs (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into t_def_text_funcs: %v", err)
	}
	var r1, r2 stdsql.NullInt64
	if err := db.QueryRow(`SELECT r1, r2 FROM t_def_text_funcs WHERE id = 1`).Scan(&r1, &r2); err != nil || !r1.Valid || r1.Int64 != 10 || !r2.Valid || r2.Int64 != 10 {
		t.Fatalf("t_def_text_funcs = (%+v, %+v, %v), want (10, 10, nil)", r1, r2, err)
	}
	if _, err := db.Exec(`CREATE TABLE t_def_coalesce_role (id INT PRIMARY KEY, r OID DEFAULT to_regrole(coalesce(current_user, 'postgres')))`); err != nil {
		t.Fatalf("CREATE TABLE with DEFAULT to_regrole(coalesce(current_user, 'postgres')): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_def_coalesce_role (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into t_def_coalesce_role: %v", err)
	}
	var rCoal stdsql.NullInt64
	if err := db.QueryRow(`SELECT r FROM t_def_coalesce_role WHERE id = 1`).Scan(&rCoal); err != nil || !rCoal.Valid || rCoal.Int64 != 10 {
		t.Fatalf("t_def_coalesce_role.r = (%+v, %v), want (10, nil)", rCoal, err)
	}
	if _, err := db.Exec(`CREATE ROLE alice_def_oid`); err != nil {
		t.Fatalf("CREATE ROLE alice_def_oid: %v", err)
	}
	var defAliceOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_def_oid')`).Scan(&defAliceOID); err != nil || !defAliceOID.Valid || defAliceOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_def_oid') = (%+v, %v), want positive OID", defAliceOID, err)
	}
	if _, err := db.Exec(`CREATE TABLE t_def_oid_cast (id INT PRIMARY KEY, r OID DEFAULT to_regrole('alice_def_oid')::oid, rq OID DEFAULT pg_catalog.to_regrole('alice_def_oid')::oid)`); err != nil {
		t.Fatalf("CREATE TABLE with DEFAULT to_regrole(...)::oid: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_def_oid_cast (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into t_def_oid_cast: %v", err)
	}
	var rCast, rqCast stdsql.NullInt64
	if err := db.QueryRow(`SELECT r, rq FROM t_def_oid_cast WHERE id = 1`).Scan(&rCast, &rqCast); err != nil || !rCast.Valid || rCast.Int64 != defAliceOID.Int64 || !rqCast.Valid || rqCast.Int64 != defAliceOID.Int64 {
		t.Fatalf("t_def_oid_cast = (%+v, %+v, %v), want (%d, %d, nil)", rCast, rqCast, err, defAliceOID.Int64, defAliceOID.Int64)
	}
	if _, err := db.Exec(`CREATE TABLE t_def_null_regrole (id INT PRIMARY KEY, r OID DEFAULT to_regrole(NULL))`); err != nil {
		t.Fatalf("CREATE TABLE with DEFAULT to_regrole(NULL): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_def_null_regrole (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT into t_def_null_regrole: %v", err)
	}
	if err := db.QueryRow(`SELECT r FROM t_def_null_regrole WHERE id = 1`).Scan(&oid); err != nil || oid.Valid {
		t.Fatalf("t_def_null_regrole.r = (%+v, %v), want (NULL, nil)", oid, err)
	}
}

func TestPGRegRoleTxAndDomainDefault(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE ROLE alice_tx`); err != nil {
		t.Fatalf("CREATE ROLE alice_tx: %v", err)
	}
	var aliceOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_tx')`).Scan(&aliceOID); err != nil || !aliceOID.Valid || aliceOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_tx') = (%+v, %v), want positive OID", aliceOID, err)
	}

	if _, err := db.Exec(`CREATE TABLE t_regrole_tx (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE t_regrole_tx: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_regrole_tx (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT t_regrole_tx: %v", err)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	var txOID stdsql.NullInt64
	if err := tx.QueryRow(`SELECT to_regrole('alice_tx') FROM t_regrole_tx WHERE id = 1`).Scan(&txOID); err != nil || !txOID.Valid || txOID.Int64 != aliceOID.Int64 {
		_ = tx.Rollback()
		t.Fatalf("tx SELECT to_regrole('alice_tx') FROM t_regrole_tx = (%+v, %v), want (%d, nil)", txOID, err, aliceOID.Int64)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if _, err := db.Exec(`CREATE DOMAIN role_oid_dom AS BIGINT DEFAULT to_regrole('alice_tx')`); err != nil {
		t.Fatalf("CREATE DOMAIN role_oid_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_regrole_dom (id INT PRIMARY KEY, r role_oid_dom)`); err != nil {
		t.Fatalf("CREATE TABLE t_regrole_dom: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_regrole_dom (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT t_regrole_dom: %v", err)
	}
	var domOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT r FROM t_regrole_dom WHERE id = 1`).Scan(&domOID); err != nil || !domOID.Valid || domOID.Int64 != aliceOID.Int64 {
		t.Fatalf("t_regrole_dom.r = (%+v, %v), want (%d, nil)", domOID, err, aliceOID.Int64)
	}
}

func TestPGRegRoleAlterAddColumnCheckAndVectorBulk(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE ROLE alice_bf`); err != nil {
		t.Fatalf("CREATE ROLE alice_bf: %v", err)
	}
	var aliceOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_bf')`).Scan(&aliceOID); err != nil || !aliceOID.Valid || aliceOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_bf') = (%+v, %v), want positive OID", aliceOID, err)
	}

	// ALTER TABLE ADD COLUMN domain default backfill (outside and inside tx).
	if _, err := db.Exec(`CREATE DOMAIN role_bf_dom AS BIGINT DEFAULT to_regrole('alice_bf')`); err != nil {
		t.Fatalf("CREATE DOMAIN role_bf_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_regrole_bf (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE t_regrole_bf: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_regrole_bf (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT t_regrole_bf: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE t_regrole_bf ADD COLUMN r role_bf_dom`); err != nil {
		t.Fatalf("ALTER TABLE t_regrole_bf ADD COLUMN: %v", err)
	}
	var bfOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT r FROM t_regrole_bf WHERE id = 1`).Scan(&bfOID); err != nil || !bfOID.Valid || bfOID.Int64 != aliceOID.Int64 {
		t.Fatalf("backfilled r = (%+v, %v), want (%d, nil)", bfOID, err, aliceOID.Int64)
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`ALTER TABLE t_regrole_bf ADD COLUMN r2 role_bf_dom`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx ALTER TABLE ADD COLUMN: %v", err)
	}
	var bfOID2 stdsql.NullInt64
	if err := tx.QueryRow(`SELECT r2 FROM t_regrole_bf WHERE id = 1`).Scan(&bfOID2); err != nil || !bfOID2.Valid || bfOID2.Int64 != aliceOID.Int64 {
		_ = tx.Rollback()
		t.Fatalf("tx backfilled r2 = (%+v, %v), want (%d, nil)", bfOID2, err, aliceOID.Int64)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// CHECK constraint using to_regrole('alice_bf').
	if _, err := db.Exec(`CREATE TABLE t_regrole_chk (id INT PRIMARY KEY, owner_oid BIGINT CHECK (owner_oid = to_regrole('alice_bf')))`); err != nil {
		t.Fatalf("CREATE TABLE t_regrole_chk: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_regrole_chk (id, owner_oid) VALUES (1, $1)`, aliceOID.Int64+1); err == nil {
		t.Fatalf("expected CHECK constraint to reject non-matching owner_oid")
	}
	if _, err := db.Exec(`INSERT INTO t_regrole_chk (id, owner_oid) VALUES (2, $1)`, aliceOID.Int64); err != nil {
		t.Fatalf("expected CHECK constraint to accept matching owner_oid %d: %v", aliceOID.Int64, err)
	}

	// Bulk vector insert with retained non-column expression to_regrole('alice_bf').
	vdb, vclose := openAlterNonWALDB(t, t.TempDir())
	defer vclose()
	if _, err := vdb.Exec(`CREATE ROLE alice_vec`); err != nil {
		t.Fatalf("CREATE ROLE alice_vec: %v", err)
	}
	var vecWantOID stdsql.NullInt64
	if err := vdb.QueryRow(`SELECT to_regrole('alice_vec')`).Scan(&vecWantOID); err != nil || !vecWantOID.Valid || vecWantOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_vec') = (%+v, %v), want positive OID", vecWantOID, err)
	}
	if _, err := vdb.Exec(`CREATE TABLE t_regrole_vec ENGINE = vector WITH (vector_field = 'emb', vector_dim = 2, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE TABLE t_regrole_vec: %v", err)
	}
	if _, err := vdb.Exec(`INSERT INTO t_regrole_vec (_id, emb, owner_oid) VALUES ('1', ?, to_regrole('alice_vec')), ('2', ?, to_regrole('alice_vec'))`, []float32{1, 2}, []float32{3, 4}); err != nil {
		t.Fatalf("bulk vector INSERT: %v", err)
	}
	var vecOID stdsql.NullInt64
	if err := vdb.QueryRow(`SELECT owner_oid FROM t_regrole_vec WHERE _id = '1'`).Scan(&vecOID); err != nil || !vecOID.Valid || vecOID.Int64 != vecWantOID.Int64 {
		t.Fatalf("bulk vector owner_oid = (%+v, %v), want (%d, nil)", vecOID, err, vecWantOID.Int64)
	}
}

func TestPGRegRoleFKCascadeAndDomainCheck(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	for _, role := range []string{"alice_fk", "alice_dom"} {
		if _, err := db.Exec(`CREATE ROLE ` + role); err != nil {
			t.Fatalf("CREATE ROLE %s: %v", role, err)
		}
	}
	var fkOID, domWantOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_fk')`).Scan(&fkOID); err != nil || !fkOID.Valid || fkOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_fk') = (%+v, %v), want positive OID", fkOID, err)
	}
	if err := db.QueryRow(`SELECT to_regrole('alice_dom')`).Scan(&domWantOID); err != nil || !domWantOID.Valid || domWantOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_dom') = (%+v, %v), want positive OID", domWantOID, err)
	}

	// FK ON UPDATE CASCADE must propagate ctx when evaluating child CHECK constraints.
	if _, err := db.Exec(`CREATE TABLE t_fk_parent (owner_oid BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE t_fk_parent: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_fk_child (id INT PRIMARY KEY, owner_oid BIGINT REFERENCES t_fk_parent(owner_oid) ON UPDATE CASCADE CHECK (owner_oid = to_regrole('alice_fk')))`); err != nil {
		t.Fatalf("CREATE TABLE t_fk_child: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_fk_parent (owner_oid) VALUES ($1)`, fkOID.Int64); err != nil {
		t.Fatalf("INSERT t_fk_parent: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_fk_child (id, owner_oid) VALUES (1, $1)`, fkOID.Int64); err != nil {
		t.Fatalf("INSERT t_fk_child: %v", err)
	}
	_, err := db.Exec(`UPDATE t_fk_parent SET owner_oid = $1 WHERE owner_oid = $2`, fkOID.Int64+1, fkOID.Int64)
	if !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("ON UPDATE CASCADE expected ErrCheckViolation, got %v", err)
	}

	// Domain CHECK (VALUE = to_regrole('alice_dom')) must reject default 0 and explicit 0 with 23514.
	if _, err := db.Exec(`CREATE DOMAIN role_chk_dom AS BIGINT DEFAULT 0 CHECK (VALUE = to_regrole('alice_dom'))`); err != nil {
		t.Fatalf("CREATE DOMAIN role_chk_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_dom_chk (id INT PRIMARY KEY, r role_chk_dom)`); err != nil {
		t.Fatalf("CREATE TABLE t_dom_chk: %v", err)
	}
	_, err = db.Exec(`INSERT INTO t_dom_chk (id) VALUES (1)`)
	assertRegRoleSQLState(t, err, "23514")

	_, err = db.Exec(`INSERT INTO t_dom_chk (id, r) VALUES (2, 0)`)
	assertRegRoleSQLState(t, err, "23514")

	if _, err := db.Exec(`INSERT INTO t_dom_chk (id, r) VALUES (3, $1)`, domWantOID.Int64); err != nil {
		t.Fatalf("expected matching domain OID %d to succeed: %v", domWantOID.Int64, err)
	}

	// Explicit domain cast SELECT 0::role_chk_dom must fail with 23514.
	var castOID stdsql.NullInt64
	err = db.QueryRow(`SELECT 0::role_chk_dom`).Scan(&castOID)
	assertRegRoleSQLState(t, err, "23514")

	// ON CONFLICT DO UPDATE SET r = 0 must fail with 23514 leaving row 3 unchanged.
	_, err = db.Exec(`INSERT INTO t_dom_chk (id, r) VALUES (3, $1) ON CONFLICT (id) DO UPDATE SET r = 0`, domWantOID.Int64)
	assertRegRoleSQLState(t, err, "23514")
	var afterConflict stdsql.NullInt64
	if err := db.QueryRow(`SELECT r FROM t_dom_chk WHERE id = 3`).Scan(&afterConflict); err != nil || !afterConflict.Valid || afterConflict.Int64 != domWantOID.Int64 {
		t.Fatalf("after rejected DO UPDATE, r = (%+v, %v), want (%d, nil)", afterConflict, err, domWantOID.Int64)
	}

	// ALTER TABLE ... ALTER COLUMN ... TYPE role_chk_dom must reject existing 0 with 23514.
	if _, err := db.Exec(`CREATE TABLE t_dom_alter (id INT PRIMARY KEY, r BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE t_dom_alter: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_dom_alter (id, r) VALUES (1, 0)`); err != nil {
		t.Fatalf("INSERT t_dom_alter: %v", err)
	}
	_, err = db.Exec(`ALTER TABLE t_dom_alter ALTER COLUMN r TYPE role_chk_dom`)
	assertRegRoleSQLState(t, err, "23514")

	// Explicit tx SELECT r::role_chk_dom FROM t_dom_alter must fail with 23514 (not accept 0).
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	var txCastOID stdsql.NullInt64
	err = tx.QueryRow(`SELECT r::role_chk_dom FROM t_dom_alter WHERE id = 1`).Scan(&txCastOID)
	_ = tx.Rollback()
	assertRegRoleSQLState(t, err, "23514")

	// IN list domain cast SELECT 0 IN (0::role_chk_dom) must fail with 23514 (not return true).
	var inMatch stdsql.NullBool
	err = db.QueryRow(`SELECT 0 IN (0::role_chk_dom)`).Scan(&inMatch)
	assertRegRoleSQLState(t, err, "23514")

	// Generated column with domain CHECK (VALUE = to_regrole('alice_dom')) must fail with 23514 for invalid computed value.
	if _, err := db.Exec(`CREATE TABLE t_dom_gen (id INT PRIMARY KEY, r role_chk_dom GENERATED ALWAYS AS (id + 1) STORED)`); err != nil {
		t.Fatalf("CREATE TABLE t_dom_gen: %v", err)
	}
	_, err = db.Exec(`INSERT INTO t_dom_gen (id) VALUES (1)`)
	assertRegRoleSQLState(t, err, "23514")
	if _, err := db.Exec(`INSERT INTO t_dom_gen (id) VALUES ($1)`, domWantOID.Int64-1); err != nil {
		t.Fatalf("expected generated domain column matching alice_dom (%d) to succeed: %v", domWantOID.Int64, err)
	}

	// Ordinary enum and ordinary domain casts with FOR UPDATE inside an explicit tx must succeed.
	if _, err := db.Exec(`CREATE TYPE ord_status_enum AS ENUM ('open', 'closed')`); err != nil {
		t.Fatalf("CREATE TYPE ord_status_enum: %v", err)
	}
	if _, err := db.Exec(`CREATE DOMAIN ord_pos_dom AS BIGINT CHECK (VALUE > 0)`); err != nil {
		t.Fatalf("CREATE DOMAIN ord_pos_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_for_upd_cast (id INT PRIMARY KEY, status TEXT, n BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE t_for_upd_cast: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_for_upd_cast (id, status, n) VALUES (1, 'open', 5)`); err != nil {
		t.Fatalf("INSERT t_for_upd_cast: %v", err)
	}
	fuTx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin FOR UPDATE tx: %v", err)
	}
	var gotStatus string
	var gotN int64
	if err := fuTx.QueryRow(`SELECT status::ord_status_enum, n::ord_pos_dom FROM t_for_upd_cast WHERE id = 1 FOR UPDATE`).Scan(&gotStatus, &gotN); err != nil || gotStatus != "open" || gotN != 5 {
		_ = fuTx.Rollback()
		t.Fatalf("FOR UPDATE enum/domain cast got (%q, %d, %v), want (\"open\", 5, nil)", gotStatus, gotN, err)
	}
	if err := fuTx.Commit(); err != nil {
		t.Fatalf("Commit FOR UPDATE tx: %v", err)
	}

	// Explicit tx SELECT SUM(r::role_chk_dom) FROM t_dom_alter must route to extended executor and return 23514.
	sumTx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin SUM tx: %v", err)
	}
	var sumVal stdsql.NullInt64
	err = sumTx.QueryRow(`SELECT SUM(r::role_chk_dom) FROM t_dom_alter`).Scan(&sumVal)
	_ = sumTx.Rollback()
	assertRegRoleSQLState(t, err, "23514")

	// SessionParamLookupFromContext must be initialized for CHECK, domain CHECK, and ON CONFLICT.
	if _, err := db.Exec(`CREATE ROLE alice_app`); err != nil {
		t.Fatalf("CREATE ROLE alice_app: %v", err)
	}
	var appOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_app')`).Scan(&appOID); err != nil || !appOID.Valid || appOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_app') = (%+v, %v), want positive OID", appOID, err)
	}
	appCtx := tdbsql.WithSessionParamLookup(context.Background(), func(k string) (string, bool) {
		if k == "application_name" {
			return "alice_app", true
		}
		return "", false
	})
	if _, err := db.ExecContext(appCtx, `CREATE TABLE t_sess_chk (id INT PRIMARY KEY, owner_oid BIGINT CHECK (owner_oid = to_regrole(current_setting('application_name'))))`); err != nil {
		t.Fatalf("CREATE TABLE t_sess_chk: %v", err)
	}
	if _, err := db.ExecContext(appCtx, `INSERT INTO t_sess_chk (id, owner_oid) VALUES (1, $1)`, appOID.Int64+1); !errors.Is(err, tdbsql.ErrCheckViolation) {
		t.Fatalf("CHECK with current_setting expected ErrCheckViolation, got %v", err)
	}
	if _, err := db.ExecContext(appCtx, `INSERT INTO t_sess_chk (id, owner_oid) VALUES (1, $1)`, appOID.Int64); err != nil {
		t.Fatalf("CHECK with current_setting valid insert: %v", err)
	}

	if _, err := db.ExecContext(appCtx, `CREATE DOMAIN sess_role_dom AS BIGINT CHECK (VALUE = to_regrole(current_setting('application_name')))`); err != nil {
		t.Fatalf("CREATE DOMAIN sess_role_dom: %v", err)
	}
	if _, err := db.ExecContext(appCtx, `CREATE TABLE t_sess_dom (id INT PRIMARY KEY, r sess_role_dom)`); err != nil {
		t.Fatalf("CREATE TABLE t_sess_dom: %v", err)
	}
	_, err = db.ExecContext(appCtx, `INSERT INTO t_sess_dom (id, r) VALUES (1, 0)`)
	assertRegRoleSQLState(t, err, "23514")
	if _, err := db.ExecContext(appCtx, `INSERT INTO t_sess_dom (id, r) VALUES (1, $1)`, appOID.Int64); err != nil {
		t.Fatalf("domain CHECK with current_setting valid insert: %v", err)
	}

	if _, err := db.ExecContext(appCtx, `INSERT INTO t_sess_chk (id, owner_oid) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET owner_oid = to_regrole(current_setting('application_name')) WHERE t_sess_chk.owner_oid = to_regrole(current_setting('application_name'))`); err != nil {
		t.Fatalf("ON CONFLICT with current_setting: %v", err)
	}

	// ON UPDATE CASCADE into a child column typed as a domain with CHECK (VALUE = to_regrole('alice_dom'))
	// must fail with 23514 and leave both parent and child original rows intact.
	if _, err := db.Exec(`CREATE TABLE t_fk_dom_parent (owner_oid BIGINT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE t_fk_dom_parent: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_fk_dom_child (id INT PRIMARY KEY, owner_oid role_chk_dom REFERENCES t_fk_dom_parent(owner_oid) ON UPDATE CASCADE)`); err != nil {
		t.Fatalf("CREATE TABLE t_fk_dom_child: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_fk_dom_parent (owner_oid) VALUES ($1)`, domWantOID.Int64); err != nil {
		t.Fatalf("INSERT t_fk_dom_parent: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_fk_dom_child (id, owner_oid) VALUES (1, $1)`, domWantOID.Int64); err != nil {
		t.Fatalf("INSERT t_fk_dom_child: %v", err)
	}
	_, err = db.Exec(`UPDATE t_fk_dom_parent SET owner_oid = $1 WHERE owner_oid = $2`, domWantOID.Int64+1, domWantOID.Int64)
	assertRegRoleSQLState(t, err, "23514")
	var parentAfter, childAfter stdsql.NullInt64
	if err := db.QueryRow(`SELECT owner_oid FROM t_fk_dom_parent`).Scan(&parentAfter); err != nil || !parentAfter.Valid || parentAfter.Int64 != domWantOID.Int64 {
		t.Fatalf("after rejected cascade, parent owner_oid = (%+v, %v), want (%d, nil)", parentAfter, err, domWantOID.Int64)
	}
	if err := db.QueryRow(`SELECT owner_oid FROM t_fk_dom_child WHERE id = 1`).Scan(&childAfter); err != nil || !childAfter.Valid || childAfter.Int64 != domWantOID.Int64 {
		t.Fatalf("after rejected cascade, child owner_oid = (%+v, %v), want (%d, nil)", childAfter, err, domWantOID.Int64)
	}
}

func TestPGRegRoleReopenDistinctOIDs(t *testing.T) {
	dir := t.TempDir()
	db1, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("open db1: %v", err)
	}
	if _, err := db1.Exec(`CREATE ROLE alice_reopen`); err != nil {
		_ = db1.Close()
		t.Fatalf("CREATE ROLE alice_reopen: %v", err)
	}
	var aliceOID stdsql.NullInt64
	if err := db1.QueryRow(`SELECT to_regrole('alice_reopen')`).Scan(&aliceOID); err != nil || !aliceOID.Valid || aliceOID.Int64 <= 0 {
		_ = db1.Close()
		t.Fatalf("alice_reopen OID = (%+v, %v), want positive OID", aliceOID, err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	db2, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("open db2: %v", err)
	}
	defer db2.Close()
	if _, err := db2.Exec(`CREATE ROLE bob_reopen`); err != nil {
		t.Fatalf("CREATE ROLE bob_reopen: %v", err)
	}
	var bobOID stdsql.NullInt64
	if err := db2.QueryRow(`SELECT to_regrole('bob_reopen')`).Scan(&bobOID); err != nil || !bobOID.Valid || bobOID.Int64 <= 0 {
		t.Fatalf("bob_reopen OID = (%+v, %v), want positive OID", bobOID, err)
	}
	if aliceOID.Int64 == bobOID.Int64 {
		t.Fatalf("expected distinct OIDs across reopen for alice_reopen and bob_reopen, both got %d", aliceOID.Int64)
	}

	// Sequential create -> drop -> create for colliding names and drop+recreate must not reuse dropped OIDs.
	if _, err := db2.Exec(`CREATE ROLE role_359298`); err != nil {
		t.Fatalf("CREATE ROLE role_359298: %v", err)
	}
	var oidFirst, oidSecond, oidRecreate stdsql.NullInt64
	if err := db2.QueryRow(`SELECT to_regrole('role_359298')`).Scan(&oidFirst); err != nil || !oidFirst.Valid || oidFirst.Int64 <= 0 {
		t.Fatalf("role_359298 OID = (%+v, %v), want positive OID", oidFirst, err)
	}
	if _, err := db2.Exec(`DROP ROLE role_359298`); err != nil {
		t.Fatalf("DROP ROLE role_359298: %v", err)
	}
	if _, err := db2.Exec(`CREATE ROLE role_360416`); err != nil {
		t.Fatalf("CREATE ROLE role_360416: %v", err)
	}
	if err := db2.QueryRow(`SELECT to_regrole('role_360416')`).Scan(&oidSecond); err != nil || !oidSecond.Valid || oidSecond.Int64 <= 0 {
		t.Fatalf("role_360416 OID = (%+v, %v), want positive OID", oidSecond, err)
	}
	if oidFirst.Int64 == oidSecond.Int64 {
		t.Fatalf("expected distinct OIDs for dropped role_359298 and new role_360416, both got %d", oidFirst.Int64)
	}
	if _, err := db2.Exec(`CREATE ROLE role_359298`); err != nil {
		t.Fatalf("recreate role_359298: %v", err)
	}
	if err := db2.QueryRow(`SELECT to_regrole('role_359298')`).Scan(&oidRecreate); err != nil || !oidRecreate.Valid || oidRecreate.Int64 <= 0 {
		t.Fatalf("recreated role_359298 OID = (%+v, %v), want positive OID", oidRecreate, err)
	}
	if oidRecreate.Int64 == oidFirst.Int64 || oidRecreate.Int64 == oidSecond.Int64 {
		t.Fatalf("recreated role_359298 OID %d must differ from previous %d and colliding %d", oidRecreate.Int64, oidFirst.Int64, oidSecond.Int64)
	}

	// Colliding role names across close + reopen must still get distinct persisted monotonic OIDs.
	dirReopen := t.TempDir()
	rdb1, err := stdsql.Open("treedb", dirReopen)
	if err != nil {
		t.Fatalf("open rdb1: %v", err)
	}
	if _, err := rdb1.Exec(`CREATE ROLE role_359298`); err != nil {
		_ = rdb1.Close()
		t.Fatalf("rdb1 CREATE ROLE role_359298: %v", err)
	}
	var rFirst stdsql.NullInt64
	if err := rdb1.QueryRow(`SELECT to_regrole('role_359298')`).Scan(&rFirst); err != nil || !rFirst.Valid || rFirst.Int64 <= 0 {
		_ = rdb1.Close()
		t.Fatalf("rdb1 role_359298 OID = (%+v, %v), want positive OID", rFirst, err)
	}
	if err := rdb1.Close(); err != nil {
		t.Fatalf("close rdb1: %v", err)
	}
	rdb2, err := stdsql.Open("treedb", dirReopen)
	if err != nil {
		t.Fatalf("open rdb2: %v", err)
	}
	defer rdb2.Close()
	if _, err := rdb2.Exec(`CREATE ROLE role_360416`); err != nil {
		t.Fatalf("rdb2 CREATE ROLE role_360416: %v", err)
	}
	var rSecond stdsql.NullInt64
	if err := rdb2.QueryRow(`SELECT to_regrole('role_360416')`).Scan(&rSecond); err != nil || !rSecond.Valid || rSecond.Int64 <= 0 {
		t.Fatalf("rdb2 role_360416 OID = (%+v, %v), want positive OID", rSecond, err)
	}
	if rFirst.Int64 == rSecond.Int64 {
		t.Fatalf("expected distinct OIDs across reopen for role_359298 and role_360416, both got %d", rFirst.Int64)
	}
}

func TestPGRegRoleConcurrentConnectorsDistinctOIDs(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()

	db1 := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db1.Close()
	db2 := stdsql.OpenDB(tdbsql.NewConnector(mgr))
	defer db2.Close()

	const perConn = 16
	oids := make(chan int64, perConn*2)
	errs := make(chan error, perConn*2)
	var wg sync.WaitGroup
	run := func(db *stdsql.DB, prefix string) {
		defer wg.Done()
		for i := 0; i < perConn; i++ {
			name := fmt.Sprintf("%s_%d", prefix, i)
			if _, err := db.Exec(`CREATE ROLE ` + name); err != nil {
				errs <- fmt.Errorf("CREATE ROLE %s: %w", name, err)
				return
			}
			var oid stdsql.NullInt64
			if err := db.QueryRow(`SELECT to_regrole($1)`, name).Scan(&oid); err != nil || !oid.Valid || oid.Int64 <= 0 {
				errs <- fmt.Errorf("to_regrole(%s) = (%+v, %v)", name, oid, err)
				return
			}
			oids <- oid.Int64
		}
	}
	wg.Add(2)
	go run(db1, "c1_role")
	go run(db2, "c2_role")
	wg.Wait()
	close(oids)
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}
	seen := make(map[int64]bool, perConn*2)
	for oid := range oids {
		if seen[oid] {
			t.Fatalf("duplicate role OID %d allocated across concurrent connectors", oid)
		}
		seen[oid] = true
	}
	if len(seen) != perConn*2 {
		t.Fatalf("got %d distinct OIDs, want %d", len(seen), perConn*2)
	}
}

func TestPGRegRolePartitionOnConflictDocAlterAndUpdateDelta(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE ROLE alice_r7`); err != nil {
		t.Fatalf("CREATE ROLE alice_r7: %v", err)
	}
	var aliceOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT to_regrole('alice_r7')`).Scan(&aliceOID); err != nil || !aliceOID.Valid || aliceOID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_r7') = (%+v, %v), want positive OID", aliceOID, err)
	}

	// 1. Partition pruning must not drop matching rows when WHERE uses to_regrole('alice_r7').
	if _, err := db.Exec(`CREATE TABLE p_regrole (id BIGINT PRIMARY KEY, v TEXT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE p_regrole: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE p_regrole_lo PARTITION OF p_regrole FOR VALUES FROM (0) TO (1000)`); err != nil {
		t.Fatalf("CREATE TABLE p_regrole_lo: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE p_regrole_hi PARTITION OF p_regrole FOR VALUES FROM (1000) TO (2147483647)`); err != nil {
		t.Fatalf("CREATE TABLE p_regrole_hi: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO p_regrole (id, v) VALUES (0, 'zero'), ($1, 'alice')`, aliceOID.Int64); err != nil {
		t.Fatalf("INSERT p_regrole: %v", err)
	}
	var pID stdsql.NullInt64
	if err := db.QueryRow(`SELECT id FROM p_regrole WHERE id = COALESCE(to_regrole('alice_r7'), 0)`).Scan(&pID); err != nil || !pID.Valid || pID.Int64 != aliceOID.Int64 {
		t.Fatalf("partitioned SELECT id = (%+v, %v), want (%d, nil)", pID, err, aliceOID.Int64)
	}

	// 2. ON CONFLICT DO UPDATE SET and WHERE must see session ctx for to_regrole('alice_r7').
	if _, err := db.Exec(`CREATE TABLE t_oc_regrole (id INT PRIMARY KEY, owner_oid BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE t_oc_regrole: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_oc_regrole (id, owner_oid) VALUES (1, $1)`, aliceOID.Int64); err != nil {
		t.Fatalf("INSERT t_oc_regrole: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_oc_regrole (id, owner_oid) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET owner_oid = to_regrole('alice_r7') + 1 WHERE t_oc_regrole.owner_oid = to_regrole('alice_r7')`); err != nil {
		t.Fatalf("ON CONFLICT DO UPDATE: %v", err)
	}
	var ocOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT owner_oid FROM t_oc_regrole WHERE id = 1`).Scan(&ocOID); err != nil || !ocOID.Valid || ocOID.Int64 != aliceOID.Int64+1 {
		t.Fatalf("after ON CONFLICT DO UPDATE, owner_oid = (%+v, %v), want (%d, nil)", ocOID, err, aliceOID.Int64+1)
	}

	// 3. Populated document table ALTER TABLE ADD COLUMN with domain DEFAULT to_regrole('alice_r7').
	if _, err := db.Exec(`CREATE DOMAIN role_doc_dom AS BIGINT DEFAULT to_regrole('alice_r7') CHECK (VALUE = to_regrole('alice_r7'))`); err != nil {
		t.Fatalf("CREATE DOMAIN role_doc_dom: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE t_doc_regrole ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE t_doc_regrole: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_doc_regrole (_id, name) VALUES ('d1', 'first')`); err != nil {
		t.Fatalf("INSERT t_doc_regrole: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE t_doc_regrole ADD COLUMN r role_doc_dom`); err != nil {
		t.Fatalf("ALTER TABLE t_doc_regrole ADD COLUMN r role_doc_dom: %v", err)
	}
	var docOID stdsql.NullInt64
	if err := db.QueryRow(`SELECT r FROM t_doc_regrole WHERE _id = 'd1'`).Scan(&docOID); err != nil || !docOID.Valid || docOID.Int64 != aliceOID.Int64 {
		t.Fatalf("t_doc_regrole.r = (%+v, %v), want (%d, nil)", docOID, err, aliceOID.Int64)
	}

	// 4. UPDATE col = col + to_regrole('alice_r7') and col = col - to_regrole('alice_r7').
	if _, err := db.Exec(`CREATE TABLE t_upd_delta (id INT PRIMARY KEY, v BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE t_upd_delta: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_upd_delta (id, v) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT t_upd_delta: %v", err)
	}
	if _, err := db.Exec(`UPDATE t_upd_delta SET v = v + to_regrole('alice_r7') WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE +: %v", err)
	}
	var updV stdsql.NullInt64
	if err := db.QueryRow(`SELECT v FROM t_upd_delta WHERE id = 1`).Scan(&updV); err != nil || !updV.Valid || updV.Int64 != 100+aliceOID.Int64 {
		t.Fatalf("after UPDATE +, v = (%+v, %v), want (%d, nil)", updV, err, 100+aliceOID.Int64)
	}
	if _, err := db.Exec(`UPDATE t_upd_delta SET v = v - to_regrole('alice_r7') WHERE id = 1`); err != nil {
		t.Fatalf("UPDATE -: %v", err)
	}
	if err := db.QueryRow(`SELECT v FROM t_upd_delta WHERE id = 1`).Scan(&updV); err != nil || !updV.Valid || updV.Int64 != 100 {
		t.Fatalf("after UPDATE -, v = (%+v, %v), want (100, nil)", updV, err)
	}

	// 5. Explicit undeclared _id in row-schema table without declared _id or PK.
	if _, err := db.Exec(`CREATE TABLE t_undeclared_id (v INT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE t_undeclared_id: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t_undeclared_id (_id, v) VALUES (to_regrole('alice_r7'), 1)`); err != nil {
		t.Fatalf("INSERT t_undeclared_id: %v", err)
	}
	var gotRowV stdsql.NullInt64
	if err := db.QueryRow(`SELECT v FROM t_undeclared_id WHERE _id = $1`, fmt.Sprintf("%d", aliceOID.Int64)).Scan(&gotRowV); err != nil || !gotRowV.Valid || gotRowV.Int64 != 1 {
		t.Fatalf("SELECT t_undeclared_id by _id=%d got (%+v, %v), want (1, nil)", aliceOID.Int64, gotRowV, err)
	}

	// 6. Single-row vs bulk vector INSERT with id = to_regrole(...).
	vdb, vclose := openAlterNonWALDB(t, t.TempDir())
	defer vclose()
	if _, err := vdb.Exec(`CREATE ROLE alice_v2`); err != nil {
		t.Fatalf("CREATE ROLE alice_v2: %v", err)
	}
	var v2OID stdsql.NullInt64
	if err := vdb.QueryRow(`SELECT to_regrole('alice_v2')`).Scan(&v2OID); err != nil || !v2OID.Valid || v2OID.Int64 <= 0 {
		t.Fatalf("to_regrole('alice_v2') = (%+v, %v), want positive OID", v2OID, err)
	}
	if _, err := vdb.Exec(`CREATE TABLE t_vec_cmp ENGINE = vector WITH (vector_field = 'emb', vector_dim = 2, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE TABLE t_vec_cmp: %v", err)
	}
	if _, err := vdb.Exec(`INSERT INTO t_vec_cmp (_id, id, emb) VALUES ('s1', to_regrole('alice_v2'), ?)`, []float32{1, 0}); err != nil {
		t.Fatalf("single-row vector INSERT: %v", err)
	}
	if _, err := vdb.Exec(`INSERT INTO t_vec_cmp (_id, id, emb) VALUES ('b1', to_regrole('alice_v2'), ?), ('b2', to_regrole('alice_v2'), ?)`, []float32{0, 1}, []float32{1, 1}); err != nil {
		t.Fatalf("bulk vector INSERT: %v", err)
	}
	var sID, bID stdsql.NullInt64
	if err := vdb.QueryRow(`SELECT id FROM t_vec_cmp WHERE _id = 's1'`).Scan(&sID); err != nil || !sID.Valid || sID.Int64 != v2OID.Int64 {
		t.Fatalf("single-row vector id = (%+v, %v), want (%d, nil)", sID, err, v2OID.Int64)
	}
	if err := vdb.QueryRow(`SELECT id FROM t_vec_cmp WHERE _id = 'b1'`).Scan(&bID); err != nil || !bID.Valid || bID.Int64 != sID.Int64 {
		t.Fatalf("bulk vector id = (%+v, %v), want (%d, nil)", bID, err, sID.Int64)
	}

	// Bulk vector fast path must decline sequence-calling expressions before row evaluation
	// so a retained-ID mismatch fallback does not double-advance nextval().
	sdb, sclose := openSeqDB(t)
	defer sclose()
	sconn, err := sdb.Conn(context.Background())
	if err != nil {
		t.Fatalf("sdb.Conn: %v", err)
	}
	defer sconn.Close()
	if _, err := sconn.ExecContext(context.Background(), `CREATE TABLE t_vec_seq ENGINE = vector WITH (vector_field = 'emb', vector_dim = 2, metric = 'cosine')`); err != nil {
		t.Fatalf("CREATE TABLE t_vec_seq: %v", err)
	}
	if _, err := sconn.ExecContext(context.Background(), `INSERT INTO t_vec_seq (_id, id, seq_v, emb) VALUES ('seq1', 'other1', nextval('s_vec_once'), ?), ('seq2', 'other2', nextval('s_vec_once'), ?)`, []float32{1, 0}, []float32{0, 1}); err != nil {
		t.Fatalf("vector INSERT with nextval and mismatched id/_id: %v", err)
	}
	var seq1, seq2, curVal int64
	if err := sconn.QueryRowContext(context.Background(), `SELECT seq_v FROM t_vec_seq WHERE _id = 'seq1'`).Scan(&seq1); err != nil || seq1 != 1 {
		t.Fatalf("seq1 seq_v = (%d, %v), want (1, nil)", seq1, err)
	}
	if err := sconn.QueryRowContext(context.Background(), `SELECT seq_v FROM t_vec_seq WHERE _id = 'seq2'`).Scan(&seq2); err != nil || seq2 != 2 {
		t.Fatalf("seq2 seq_v = (%d, %v), want (2, nil)", seq2, err)
	}
	if err := sconn.QueryRowContext(context.Background(), `SELECT currval('s_vec_once')`).Scan(&curVal); err != nil || curVal != 2 {
		t.Fatalf("currval('s_vec_once') = (%d, %v), want (2, nil)", curVal, err)
	}
}
