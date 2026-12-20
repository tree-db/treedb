package sql_test

import (
	stdsql "database/sql"
	"errors"
	"testing"

	tdbsql "treedb.dev/sql"
)

func assertTempSchemaSQLState(t *testing.T, err error, wantCode string) {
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

func TestPGTempSchemaFuncs(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	t.Run("pg_my_temp_schema", func(t *testing.T) {
		for _, q := range []string{
			`SELECT pg_my_temp_schema()`,
			`SELECT pg_catalog.pg_my_temp_schema()`,
			`SELECT PG_CATALOG.Pg_My_Temp_Schema()`,
		} {
			var got stdsql.NullInt64
			if err := db.QueryRow(q).Scan(&got); err != nil || !got.Valid || got.Int64 != 0 {
				t.Fatalf("%s = (%+v, %v), want (0, nil)", q, got, err)
			}
		}

		var got stdsql.NullInt64
		err := db.QueryRow(`SELECT pg_my_temp_schema(1)`).Scan(&got)
		assertTempSchemaSQLState(t, err, "42883")

		err = db.QueryRow(`SELECT pg_catalog.pg_my_temp_schema(1)`).Scan(&got)
		assertTempSchemaSQLState(t, err, "42883")

		err = db.QueryRow(`SELECT pg_my_temp_schema(*)`).Scan(&got)
		assertTempSchemaSQLState(t, err, "42883")
	})

	t.Run("pg_is_other_temp_schema", func(t *testing.T) {
		for _, q := range []string{
			`SELECT pg_is_other_temp_schema(0)`,
			`SELECT pg_is_other_temp_schema(16384)`,
			`SELECT pg_is_other_temp_schema(4294967295)`,
			`SELECT pg_catalog.pg_is_other_temp_schema(2200)`,
			`SELECT PG_CATALOG.Pg_Is_Other_Temp_Schema(2200)`,
			`SELECT pg_is_other_temp_schema('2200')`,
		} {
			var got stdsql.NullBool
			if err := db.QueryRow(q).Scan(&got); err != nil || !got.Valid || got.Bool {
				t.Fatalf("%s = (%+v, %v), want (false, nil)", q, got, err)
			}
		}

		var got stdsql.NullBool
		err := db.QueryRow(`SELECT pg_is_other_temp_schema(4294967296)`).Scan(&got)
		assertTempSchemaSQLState(t, err, "22003")

		err = db.QueryRow(`SELECT pg_is_other_temp_schema(-1)`).Scan(&got)
		assertTempSchemaSQLState(t, err, "22003")

		if err := db.QueryRow(`SELECT pg_is_other_temp_schema($1)`, "2200").Scan(&got); err != nil || !got.Valid || got.Bool {
			t.Fatalf("pg_is_other_temp_schema($1='2200') = (%+v, %v), want (false, nil)", got, err)
		}

		if err := db.QueryRow(`SELECT pg_is_other_temp_schema(NULL)`).Scan(&got); err != nil || got.Valid {
			t.Fatalf("pg_is_other_temp_schema(NULL) = (%+v, %v), want (NULL, nil)", got, err)
		}

		if err := db.QueryRow(`SELECT pg_catalog.pg_is_other_temp_schema(NULL)`).Scan(&got); err != nil || got.Valid {
			t.Fatalf("pg_catalog.pg_is_other_temp_schema(NULL) = (%+v, %v), want (NULL, nil)", got, err)
		}

		err = db.QueryRow(`SELECT pg_is_other_temp_schema('not_an_oid')`).Scan(&got)
		assertTempSchemaSQLState(t, err, "22P02")

		err = db.QueryRow(`SELECT pg_is_other_temp_schema('999999999999999999999999')`).Scan(&got)
		assertTempSchemaSQLState(t, err, "22003")

		err = db.QueryRow(`SELECT pg_is_other_temp_schema()`).Scan(&got)
		assertTempSchemaSQLState(t, err, "42883")

		err = db.QueryRow(`SELECT pg_is_other_temp_schema(1, 2)`).Scan(&got)
		assertTempSchemaSQLState(t, err, "42883")

		err = db.QueryRow(`SELECT pg_catalog.pg_is_other_temp_schema()`).Scan(&got)
		assertTempSchemaSQLState(t, err, "42883")
	})
}
