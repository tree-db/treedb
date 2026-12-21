package sql_test

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"testing"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestSQLPGCatalogMigrate832Tables(t *testing.T) {
	dir := t.TempDir()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, name TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_items_name ON items (name)`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	// pg_database (qualified and unqualified)
	for _, tbl := range []string{"pg_catalog.pg_database", "pg_database"} {
		var oid, datdba, encoding, dattablespace int64
		var datname string
		var datistemplate, datallowconn bool
		err := db.QueryRow(`SELECT oid, datname, datdba, encoding, dattablespace, datistemplate, datallowconn FROM `+tbl).
			Scan(&oid, &datname, &datdba, &encoding, &dattablespace, &datistemplate, &datallowconn)
		if err != nil {
			t.Fatalf("%s query: %v", tbl, err)
		}
		if oid < 16384 || datname == "" || datdba != 10 || encoding != 6 || dattablespace != 1663 || datistemplate || !datallowconn {
			t.Fatalf("%s unexpected row: oid=%d name=%q dba=%d enc=%d ts=%d tmpl=%v allow=%v",
				tbl, oid, datname, datdba, encoding, dattablespace, datistemplate, datallowconn)
		}
	}

	// pg_tablespace (qualified and unqualified)
	for _, tbl := range []string{"pg_catalog.pg_tablespace", "pg_tablespace"} {
		var defOID, globOID, owner int64
		if err := db.QueryRow(`SELECT oid, spcowner FROM `+tbl+` WHERE spcname = 'pg_default'`).Scan(&defOID, &owner); err != nil {
			t.Fatalf("%s pg_default: %v", tbl, err)
		}
		if defOID != 1663 || owner != 10 {
			t.Fatalf("%s pg_default = (%d, %d), want (1663, 10)", tbl, defOID, owner)
		}
		if err := db.QueryRow(`SELECT oid FROM ` + tbl + ` WHERE spcname = 'pg_global'`).Scan(&globOID); err != nil || globOID != 1664 {
			t.Fatalf("%s pg_global = (%d, %v), want (1664, nil)", tbl, globOID, err)
		}
	}

	// pg_constraint (qualified and unqualified)
	for _, tbl := range []string{"pg_catalog.pg_constraint", "pg_constraint"} {
		var conName, conType string
		var conOID, conNS, conRelID, conIndID int64
		err := db.QueryRow(`SELECT c.oid, c.conname, c.connamespace, c.contype, c.conrelid, c.conindid
			FROM `+tbl+` c
			JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
			JOIN pg_catalog.pg_index i ON i.indexrelid = c.conindid AND i.indrelid = t.oid
			WHERE t.relname = 'items' AND c.contype = 'p'`).
			Scan(&conOID, &conName, &conNS, &conType, &conRelID, &conIndID)
		if err != nil {
			t.Fatalf("%s join query: %v", tbl, err)
		}
		if conOID < 16384 || conName != "items_pkey" || conNS != 2200 || conType != "p" || conRelID < 16384 || conIndID < 16384 {
			t.Fatalf("%s unexpected row: oid=%d name=%q ns=%d type=%q rel=%d ind=%d",
				tbl, conOID, conName, conNS, conType, conRelID, conIndID)
		}
		var nonPKCount int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ` + tbl + ` c
			JOIN pg_catalog.pg_class x ON x.oid = c.conindid
			WHERE x.relname = 'idx_items_name'`).Scan(&nonPKCount); err != nil || nonPKCount != 0 {
			t.Fatalf("%s secondary index constraint count = (%d, %v), want (0, nil)", tbl, nonPKCount, err)
		}
	}

	// pg_inherits (qualified and unqualified)
	for _, tbl := range []string{"pg_catalog.pg_inherits", "pg_inherits"} {
		var count int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ` + tbl + ` WHERE inhrelid = 0 AND inhparent = 0 AND inhseqno = 0`).Scan(&count); err != nil || count != 0 {
			t.Fatalf("%s count = (%d, %v), want (0, nil)", tbl, count, err)
		}
	}
}

func TestSQLPGCatalogMigrate832Funcs(t *testing.T) {
	dir := t.TempDir()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE SCHEMA app`); err != nil {
		t.Fatalf("CREATE SCHEMA app: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE app.notes (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE app.notes: %v", err)
	}

	// to_regnamespace (qualified and unqualified)
	var nsOID int64
	for _, q := range []string{
		`SELECT to_regnamespace('public')`,
		`SELECT pg_catalog.to_regnamespace('public')`,
	} {
		if err := db.QueryRow(q).Scan(&nsOID); err != nil || nsOID != 2200 {
			t.Fatalf("%s = (%d, %v), want (2200, nil)", q, nsOID, err)
		}
	}
	if err := db.QueryRow(`SELECT pg_catalog.to_regnamespace('pg_catalog')`).Scan(&nsOID); err != nil || nsOID != 11 {
		t.Fatalf("to_regnamespace(pg_catalog) = (%d, %v), want (11, nil)", nsOID, err)
	}
	var wantAppNS, gotAppNS int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'app'`).Scan(&wantAppNS); err != nil {
		t.Fatalf("pg_namespace app: %v", err)
	}
	if err := db.QueryRow(`SELECT pg_catalog.to_regnamespace('app')`).Scan(&gotAppNS); err != nil || gotAppNS != wantAppNS {
		t.Fatalf("to_regnamespace(app) = (%d, %v), want (%d, nil)", gotAppNS, err, wantAppNS)
	}
	var nullOID stdsql.NullInt64
	for _, q := range []string{
		`SELECT pg_catalog.to_regnamespace('does_not_exist')`,
		`SELECT pg_catalog.to_regnamespace(NULL)`,
		`SELECT to_regnamespace('does_not_exist')`,
	} {
		if err := db.QueryRow(q).Scan(&nullOID); err != nil || nullOID.Valid {
			t.Fatalf("%s = (%+v, %v), want (NULL, nil)", q, nullOID, err)
		}
	}

	// to_regclass (qualified and unqualified)
	var wantItemsOID, wantNotesOID int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'items'`).Scan(&wantItemsOID); err != nil {
		t.Fatalf("pg_class items: %v", err)
	}
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'notes'`).Scan(&wantNotesOID); err != nil {
		t.Fatalf("pg_class notes: %v", err)
	}
	for _, tc := range []struct {
		q    string
		want int64
	}{
		{`SELECT to_regclass('items')`, wantItemsOID},
		{`SELECT pg_catalog.to_regclass('items')`, wantItemsOID},
		{`SELECT pg_catalog.to_regclass('public.items')`, wantItemsOID},
		{`SELECT pg_catalog.to_regclass('app.notes')`, wantNotesOID},
		{`SELECT pg_catalog.to_regclass('"app"."notes"')`, wantNotesOID},
	} {
		var got int64
		if err := db.QueryRow(tc.q).Scan(&got); err != nil || got != tc.want {
			t.Fatalf("%s = (%d, %v), want (%d, nil)", tc.q, got, err, tc.want)
		}
	}
	for _, q := range []string{
		`SELECT pg_catalog.to_regclass('missing_table')`,
		`SELECT pg_catalog.to_regclass('app.missing')`,
		`SELECT pg_catalog.to_regclass(NULL)`,
	} {
		if err := db.QueryRow(q).Scan(&nullOID); err != nil || nullOID.Valid {
			t.Fatalf("%s = (%+v, %v), want (NULL, nil)", q, nullOID, err)
		}
	}

	// current_setting('default_tablespace') (qualified and unqualified)
	for _, q := range []string{
		`SELECT current_setting('default_tablespace')`,
		`SELECT pg_catalog.current_setting('default_tablespace')`,
	} {
		var val string
		if err := db.QueryRow(q).Scan(&val); err != nil || val != "" {
			t.Fatalf("%s = (%q, %v), want ('', nil)", q, val, err)
		}
	}

	// set_config (qualified and unqualified)
	for _, q := range []string{
		`SELECT set_config('search_path', 'app, public', false)`,
		`SELECT pg_catalog.set_config('search_path', 'app, public', false)`,
	} {
		var val string
		if err := db.QueryRow(q).Scan(&val); err != nil || val != "app, public" {
			t.Fatalf("%s = (%q, %v), want ('app, public', nil)", q, val, err)
		}
	}
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer func() { _ = conn.Close() }()
	var emptySP string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('search_path', '', false)`).Scan(&emptySP); err != nil || emptySP != "" {
		t.Fatalf("set_config empty search_path = (%q, %v), want ('', nil)", emptySP, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.to_regclass('items')`).Scan(&nullOID); err != nil || nullOID.Valid {
		t.Fatalf("to_regclass('items') with empty search_path = (%+v, %v), want (NULL, nil)", nullOID, err)
	}
	var qualOID int64
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.to_regclass('public.items')`).Scan(&qualOID); err != nil || qualOID != wantItemsOID {
		t.Fatalf("to_regclass('public.items') with empty search_path = (%d, %v), want (%d, nil)", qualOID, err, wantItemsOID)
	}

	// Direct database/sql conn persists set_config settings and reverts local changes on ROLLBACK.
	var appName string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'worker', false)`).Scan(&appName); err != nil || appName != "worker" {
		t.Fatalf("set_config application_name = (%q, %v), want ('worker', nil)", appName, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "worker" {
		t.Fatalf("current_setting application_name = (%q, %v), want ('worker', nil)", appName, err)
	}
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'tx-worker', true)`).Scan(&appName); err != nil || appName != "tx-worker" {
		_ = tx.Rollback()
		t.Fatalf("tx set_config application_name = (%q, %v), want ('tx-worker', nil)", appName, err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "tx-worker" {
		_ = tx.Rollback()
		t.Fatalf("tx current_setting application_name = (%q, %v), want ('tx-worker', nil)", appName, err)
	}
	if _, err := tx.ExecContext(context.Background(), `SAVEPOINT sp_cfg`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SAVEPOINT sp_cfg: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'sp-worker', true)`).Scan(&appName); err != nil || appName != "sp-worker" {
		_ = tx.Rollback()
		t.Fatalf("sp set_config application_name = (%q, %v), want ('sp-worker', nil)", appName, err)
	}
	if _, err := tx.ExecContext(context.Background(), `ROLLBACK TO SAVEPOINT sp_cfg`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("ROLLBACK TO SAVEPOINT sp_cfg: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "tx-worker" {
		_ = tx.Rollback()
		t.Fatalf("post-savepoint-rollback current_setting application_name = (%q, %v), want ('tx-worker', nil)", appName, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "worker" {
		t.Fatalf("post-rollback current_setting application_name = (%q, %v), want ('worker', nil)", appName, err)
	}

	// Non-local set_config changes inside a rolled-back transaction are reverted,
	// while non-local changes inside a committed transaction persist.
	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx non-local rollback: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'rolled-back-sess', false)`).Scan(&appName); err != nil || appName != "rolled-back-sess" {
		_ = tx.Rollback()
		t.Fatalf("tx non-local set_config = (%q, %v), want ('rolled-back-sess', nil)", appName, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback non-local: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "worker" {
		t.Fatalf("post-non-local-rollback current_setting = (%q, %v), want ('worker', nil)", appName, err)
	}

	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx non-local commit: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'committed-sess', false)`).Scan(&appName); err != nil || appName != "committed-sess" {
		_ = tx.Rollback()
		t.Fatalf("tx non-local commit set_config = (%q, %v), want ('committed-sess', nil)", appName, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit non-local: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "committed-sess" {
		t.Fatalf("post-commit current_setting = (%q, %v), want ('committed-sess', nil)", appName, err)
	}

	// Earlier local setting must not overwrite a later non-local setting on COMMIT.
	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx local-then-nonlocal: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'temp-local', true)`).Scan(&appName); err != nil || appName != "temp-local" {
		_ = tx.Rollback()
		t.Fatalf("tx local set_config = (%q, %v), want ('temp-local', nil)", appName, err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'persist-nonlocal', false)`).Scan(&appName); err != nil || appName != "persist-nonlocal" {
		_ = tx.Rollback()
		t.Fatalf("tx nonlocal set_config = (%q, %v), want ('persist-nonlocal', nil)", appName, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit local-then-nonlocal: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "persist-nonlocal" {
		t.Fatalf("post-commit local-then-nonlocal = (%q, %v), want ('persist-nonlocal', nil)", appName, err)
	}

	// Direct database/sql search_path reflects set_config in current_setting('search_path')
	// and reverts non-local changes on ROLLBACK.
	var curSP string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('search_path', 'app, public', false)`).Scan(&curSP); err != nil || curSP != "app, public" {
		t.Fatalf("set_config search_path = (%q, %v), want ('app, public', nil)", curSP, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('search_path')`).Scan(&curSP); err != nil || curSP != "app, public" {
		t.Fatalf("current_setting search_path = (%q, %v), want ('app, public', nil)", curSP, err)
	}
	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx search_path rollback: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('search_path', 'public', false)`).Scan(&curSP); err != nil || curSP != "public" {
		_ = tx.Rollback()
		t.Fatalf("tx set_config search_path = (%q, %v), want ('public', nil)", curSP, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback search_path: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('search_path')`).Scan(&curSP); err != nil || curSP != "app, public" {
		t.Fatalf("post-rollback current_setting search_path = (%q, %v), want ('app, public', nil)", curSP, err)
	}

	// SET LOCAL search_path combined with set_config('search_path', ..., true) restores pre-tx value.
	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx unified search_path: %v", err)
	}
	if _, err := tx.ExecContext(context.Background(), `SET LOCAL search_path TO public`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SET LOCAL search_path: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('search_path', 'other', true)`).Scan(&curSP); err != nil || curSP != "other" {
		_ = tx.Rollback()
		t.Fatalf("tx set_config search_path other = (%q, %v), want ('other', nil)", curSP, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit unified search_path: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('search_path')`).Scan(&curSP); err != nil || curSP != "app, public" {
		t.Fatalf("post-commit unified search_path = (%q, %v), want ('app, public', nil)", curSP, err)
	}

	// to_regclass expands $user to postgres.
	if _, err := db.Exec(`CREATE SCHEMA postgres`); err != nil {
		t.Fatalf("CREATE SCHEMA postgres: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE postgres.user_items (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE postgres.user_items: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE public.user_items (id BIGINT NOT NULL PRIMARY KEY) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE public.user_items: %v", err)
	}
	var wantPGUserOID, gotUserOID int64
	if err := db.QueryRow(`SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'postgres' AND c.relname = 'user_items'`).Scan(&wantPGUserOID); err != nil {
		t.Fatalf("postgres.user_items oid: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('search_path', '"$user", public', false)`).Scan(&curSP); err != nil {
		t.Fatalf("set_config $user search_path: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.to_regclass('user_items')`).Scan(&gotUserOID); err != nil || gotUserOID != wantPGUserOID {
		t.Fatalf("to_regclass('user_items') with $user = (%d, %v), want postgres.user_items (%d, nil)", gotUserOID, err, wantPGUserOID)
	}
	// Under DEFAULT search_path, currentSearchPath() is ["public"], matching SQL table resolution.
	var wantPubUserOID int64
	if err := db.QueryRow(`SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = 'user_items'`).Scan(&wantPubUserOID); err != nil {
		t.Fatalf("public.user_items oid: %v", err)
	}
	if _, err := conn.ExecContext(context.Background(), `SET search_path TO DEFAULT`); err != nil {
		t.Fatalf("SET search_path TO DEFAULT: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.to_regclass('user_items')`).Scan(&gotUserOID); err != nil || gotUserOID != wantPubUserOID {
		t.Fatalf("to_regclass('user_items') under DEFAULT = (%d, %v), want public.user_items (%d, nil)", gotUserOID, err, wantPubUserOID)
	}

	// set_config(name, NULL, is_local) resets the setting to its default.
	var tz string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('timezone', 'America/New_York', false)`).Scan(&tz); err != nil || tz != "America/New_York" {
		t.Fatalf("set_config timezone = (%q, %v), want ('America/New_York', nil)", tz, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('timezone', NULL, false)`).Scan(&tz); err != nil || tz != "UTC" {
		t.Fatalf("set_config timezone NULL = (%q, %v), want ('UTC', nil)", tz, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('timezone')`).Scan(&tz); err != nil || tz != "UTC" {
		t.Fatalf("current_setting timezone after reset = (%q, %v), want ('UTC', nil)", tz, err)
	}

	// sessionParams overrides built-in connection settings like treedb.aggregate_metadata.
	var aggMeta string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('treedb.aggregate_metadata', 'off', false)`).Scan(&aggMeta); err != nil || aggMeta != "off" {
		t.Fatalf("set_config treedb.aggregate_metadata = (%q, %v), want ('off', nil)", aggMeta, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('treedb.aggregate_metadata')`).Scan(&aggMeta); err != nil || aggMeta != "off" {
		t.Fatalf("current_setting treedb.aggregate_metadata = (%q, %v), want ('off', nil)", aggMeta, err)
	}
	if _, err := conn.ExecContext(context.Background(), `RESET treedb.aggregate_metadata`); err != nil {
		t.Fatalf("RESET treedb.aggregate_metadata: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('treedb.aggregate_metadata')`).Scan(&aggMeta); err != nil || aggMeta != "auto" {
		t.Fatalf("post-RESET current_setting treedb.aggregate_metadata = (%q, %v), want ('auto', nil)", aggMeta, err)
	}

	// RESET ALL clears all set_config overrides (not just built-in settings).
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'before-reset-all', false)`).Scan(&appName); err != nil || appName != "before-reset-all" {
		t.Fatalf("set_config application_name before RESET ALL = (%q, %v)", appName, err)
	}
	if _, err := conn.ExecContext(context.Background(), `RESET ALL`); err != nil {
		t.Fatalf("RESET ALL: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "" {
		t.Fatalf("post-RESET-ALL current_setting application_name = (%q, %v), want ('', nil)", appName, err)
	}

	// max_memory_bytes and treedb.max_memory_bytes share one canonical override key.
	var maxMem string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('treedb.max_memory_bytes', '2MB', false)`).Scan(&maxMem); err != nil || maxMem != "2MB" {
		t.Fatalf("set_config treedb.max_memory_bytes = (%q, %v), want ('2MB', nil)", maxMem, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('max_memory_bytes')`).Scan(&maxMem); err != nil || maxMem != "2MB" {
		t.Fatalf("current_setting max_memory_bytes = (%q, %v), want ('2MB', nil)", maxMem, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('max_memory_bytes', '4MB', false)`).Scan(&maxMem); err != nil || maxMem != "4MB" {
		t.Fatalf("set_config max_memory_bytes = (%q, %v), want ('4MB', nil)", maxMem, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('treedb.max_memory_bytes')`).Scan(&maxMem); err != nil || maxMem != "4MB" {
		t.Fatalf("current_setting treedb.max_memory_bytes = (%q, %v), want ('4MB', nil)", maxMem, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('max_memory_bytes', 'garbage', false)`).Scan(&maxMem); err == nil {
		t.Fatalf("expected validation error for invalid max_memory_bytes")
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('treedb.aggregate_metadata', 'bogus', false)`).Scan(&aggMeta); err == nil {
		t.Fatalf("expected validation error for invalid treedb.aggregate_metadata")
	}

	// Resetting built-in setting via set_config(NULL) inside a tx takes effect on COMMIT and reverts on ROLLBACK.
	if _, err := conn.ExecContext(context.Background(), `SET treedb.aggregate_metadata TO off`); err != nil {
		t.Fatalf("SET treedb.aggregate_metadata TO off: %v", err)
	}
	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx reset builtin rollback: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('treedb.aggregate_metadata', NULL, false)`).Scan(&aggMeta); err != nil || aggMeta != "auto" {
		_ = tx.Rollback()
		t.Fatalf("tx reset treedb.aggregate_metadata = (%q, %v), want ('auto', nil)", aggMeta, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback reset builtin: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('treedb.aggregate_metadata')`).Scan(&aggMeta); err != nil || aggMeta != "off" {
		t.Fatalf("post-rollback treedb.aggregate_metadata = (%q, %v), want ('off', nil)", aggMeta, err)
	}
	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx reset builtin commit: %v", err)
	}
	if err := tx.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('treedb.aggregate_metadata', NULL, false)`).Scan(&aggMeta); err != nil || aggMeta != "auto" {
		_ = tx.Rollback()
		t.Fatalf("tx commit reset treedb.aggregate_metadata = (%q, %v), want ('auto', nil)", aggMeta, err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit reset builtin: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('treedb.aggregate_metadata')`).Scan(&aggMeta); err != nil || aggMeta != "auto" {
		t.Fatalf("post-commit treedb.aggregate_metadata = (%q, %v), want ('auto', nil)", aggMeta, err)
	}

	// jsonb_build_object (qualified and unqualified)
	for _, q := range []string{
		`SELECT jsonb_build_object('a', 1, 'b', 'hi', 'c', true, 'd', NULL)`,
		`SELECT pg_catalog.jsonb_build_object('a', 1, 'b', 'hi', 'c', true, 'd', NULL)`,
	} {
		var raw string
		if err := db.QueryRow(q).Scan(&raw); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(raw), &obj); err != nil {
			t.Fatalf("%s invalid json %q: %v", q, raw, err)
		}
		if obj["a"] != float64(1) || obj["b"] != "hi" || obj["c"] != true || obj["d"] != nil {
			t.Fatalf("%s got %v", q, obj)
		}
	}
	var empty string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object()`).Scan(&empty); err != nil || empty != "{}" {
		t.Fatalf("empty jsonb_build_object = (%q, %v), want ('{}', nil)", empty, err)
	}
	var nested string
	for _, q := range []string{
		`SELECT jsonb_build_object('outer', jsonb_build_object('inner', 1))`,
		`SELECT pg_catalog.jsonb_build_object('outer', pg_catalog.jsonb_build_object('inner', 1))`,
	} {
		if err := db.QueryRow(q).Scan(&nested); err != nil || nested != `{"outer":{"inner":1}}` {
			t.Fatalf("%s = (%q, %v), want ('{\"outer\":{\"inner\":1}}', nil)", q, nested, err)
		}
	}
	var mixedJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('doc', '{"a": 1}'::jsonb, 'raw', '{"a": 1}')`).Scan(&mixedJSON); err != nil {
		t.Fatalf("mixed jsonb_build_object: %v", err)
	}
	if mixedJSON != `{"doc":{"a":1},"raw":"{\"a\": 1}"}` {
		t.Fatalf("mixed jsonb_build_object = %q, want %q", mixedJSON, `{"doc":{"a":1},"raw":"{\"a\": 1}"}`)
	}

	// JSONB column values are embedded as raw JSON while TEXT columns remain quoted.
	if _, err := db.Exec(`CREATE TABLE jdocs (id BIGINT NOT NULL PRIMARY KEY, doc JSONB, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE jdocs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO jdocs (id, doc, note) VALUES (1, '{"a":1}'::jsonb, '{"a":1}')`); err != nil {
		t.Fatalf("INSERT jdocs: %v", err)
	}
	var fromCols string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('doc', doc, 'note', note) FROM jdocs WHERE id = 1`).Scan(&fromCols); err != nil {
		t.Fatalf("jsonb_build_object from cols: %v", err)
	}
	if fromCols != `{"doc":{"a":1},"note":"{\"a\":1}"}` {
		t.Fatalf("jsonb_build_object from cols = %q, want %q", fromCols, `{"doc":{"a":1},"note":"{\"a\":1}"}`)
	}

	// Duplicate keys resolve with last-value-wins semantics.
	var dedup string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('a', 1, 'b', 'keep', 'a', 2)`).Scan(&dedup); err != nil {
		t.Fatalf("duplicate key jsonb_build_object: %v", err)
	}
	if dedup != `{"a":2,"b":"keep"}` {
		t.Fatalf("duplicate key jsonb_build_object = %q, want %q", dedup, `{"a":2,"b":"keep"}`)
	}

	// JSON-typed array elements inside jsonb_build_object remain raw JSON.
	var arrJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('arr', ARRAY[pg_catalog.jsonb_build_object('a', 1)])`).Scan(&arrJSON); err != nil {
		t.Fatalf("array of jsonb_build_object: %v", err)
	}
	if arrJSON != `{"arr":[{"a":1}]}` {
		t.Fatalf("array of jsonb_build_object = %q, want %q", arrJSON, `{"arr":[{"a":1}]}`)
	}

	// Stored JSONB[] array columns embed elements as raw JSON objects.
	if _, err := db.Exec(`CREATE TABLE jdocs_arr (id BIGINT NOT NULL PRIMARY KEY, docs JSONB[]) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE jdocs_arr: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO jdocs_arr (id, docs) VALUES (1, ARRAY['{"a":1}'::jsonb, '{"b":2}'::jsonb])`); err != nil {
		t.Fatalf("INSERT jdocs_arr: %v", err)
	}
	var docsArrJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', docs) FROM jdocs_arr WHERE id = 1`).Scan(&docsArrJSON); err != nil {
		t.Fatalf("jsonb_build_object from JSONB[]: %v", err)
	}
	if docsArrJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from JSONB[] = %q, want %q", docsArrJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}
	if _, err := db.Exec(`INSERT INTO jdocs_arr (id, docs) VALUES (2, ARRAY[ARRAY['{"a":1}'::jsonb]])`); err != nil {
		t.Fatalf("INSERT jdocs_arr 2D: %v", err)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', docs) FROM jdocs_arr WHERE id = 2`).Scan(&docsArrJSON); err != nil {
		t.Fatalf("jsonb_build_object from 2D JSONB[]: %v", err)
	}
	if docsArrJSON != `{"docs":[[{"a":1}]]}` {
		t.Fatalf("jsonb_build_object from 2D JSONB[] = %q, want %q", docsArrJSON, `{"docs":[[{"a":1}]]}`)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', COALESCE(docs, ARRAY[]::jsonb[])) FROM jdocs_arr WHERE id = 1`).Scan(&docsArrJSON); err != nil {
		t.Fatalf("jsonb_build_object from COALESCE(JSONB[]): %v", err)
	}
	if docsArrJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from COALESCE(JSONB[]) = %q, want %q", docsArrJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('arr', COALESCE(ARRAY[pg_catalog.jsonb_build_object('a', 1)], ARRAY[]::jsonb[]))`).Scan(&docsArrJSON); err != nil {
		t.Fatalf("jsonb_build_object from COALESCE(ARRAY[jsonb_build_object]): %v", err)
	}
	if docsArrJSON != `{"arr":[{"a":1}]}` {
		t.Fatalf("jsonb_build_object from COALESCE(ARRAY[jsonb_build_object]) = %q, want %q", docsArrJSON, `{"arr":[{"a":1}]}`)
	}

	// TEXT[] columns keep element strings quoted even when they look like JSON literals.
	if _, err := db.Exec(`CREATE TABLE tdocs_arr (id BIGINT NOT NULL PRIMARY KEY, tags TEXT[]) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE tdocs_arr: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO tdocs_arr (id, tags) VALUES (1, ARRAY['1', 'true'])`); err != nil {
		t.Fatalf("INSERT tdocs_arr: %v", err)
	}
	var tagsArrJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('tags', tags) FROM tdocs_arr WHERE id = 1`).Scan(&tagsArrJSON); err != nil {
		t.Fatalf("jsonb_build_object from TEXT[]: %v", err)
	}
	if tagsArrJSON != `{"tags":["1","true"]}` {
		t.Fatalf("jsonb_build_object from TEXT[] = %q, want %q", tagsArrJSON, `{"tags":["1","true"]}`)
	}

	// In-memory JOIN lowering preserves JSONB[] element types.
	var joinDocsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', a.docs) FROM jdocs_arr a JOIN jdocs_arr b ON a.id = b.id WHERE a.id = 1`).Scan(&joinDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from JOIN JSONB[]: %v", err)
	}
	if joinDocsJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from JOIN JSONB[] = %q, want %q", joinDocsJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}

	// Explicit ::jsonb[] cast preserves JSON element typing.
	var castDocsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', ARRAY['{"a":1}'::jsonb]::jsonb[])`).Scan(&castDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from ::jsonb[] cast: %v", err)
	}
	if castDocsJSON != `{"docs":[{"a":1}]}` {
		t.Fatalf("jsonb_build_object from ::jsonb[] cast = %q, want %q", castDocsJSON, `{"docs":[{"a":1}]}`)
	}

	// CASE expression preserves JSONB[] element typing.
	var caseDocsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', CASE WHEN id = 1 THEN docs ELSE ARRAY[]::jsonb[] END) FROM jdocs_arr WHERE id = 1`).Scan(&caseDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from CASE JSONB[]: %v", err)
	}
	if caseDocsJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from CASE JSONB[] = %q, want %q", caseDocsJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}

	// Differently sized CASE JSONB array literal arms both embed elements as raw JSON.
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', CASE WHEN false THEN ARRAY[pg_catalog.jsonb_build_object('x', 0)] ELSE ARRAY[pg_catalog.jsonb_build_object('a', 1), pg_catalog.jsonb_build_object('b', 2)] END)`).Scan(&caseDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from differently sized CASE JSONB array literals: %v", err)
	}
	if caseDocsJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from differently sized CASE JSONB array literals = %q, want %q", caseDocsJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}

	// NULLIF preserves JSON array element typing from its first argument.
	var nullifDocsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', NULLIF(ARRAY['{"a":1}'::jsonb], NULL))`).Scan(&nullifDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from NULLIF JSONB[]: %v", err)
	}
	if nullifDocsJSON != `{"docs":[{"a":1}]}` {
		t.Fatalf("jsonb_build_object from NULLIF JSONB[] = %q, want %q", nullifDocsJSON, `{"docs":[{"a":1}]}`)
	}

	// Subscripting a JSONB[] column or array literal preserves element JSON typing.
	var subDocJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('doc', docs[1]) FROM jdocs_arr WHERE id = 1`).Scan(&subDocJSON); err != nil {
		t.Fatalf("jsonb_build_object from docs[1]: %v", err)
	}
	if subDocJSON != `{"doc":{"a":1}}` {
		t.Fatalf("jsonb_build_object from docs[1] = %q, want %q", subDocJSON, `{"doc":{"a":1}}`)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('doc', (ARRAY['{"a":1}'::jsonb, '{"b":2}'::jsonb])[2])`).Scan(&subDocJSON); err != nil {
		t.Fatalf("jsonb_build_object from array literal subscript: %v", err)
	}
	if subDocJSON != `{"doc":{"b":2}}` {
		t.Fatalf("jsonb_build_object from array literal subscript = %q, want %q", subDocJSON, `{"doc":{"b":2}}`)
	}

	// Untyped NULL array element does not suppress JSON element typing in CASE merge.
	var nullArmJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', CASE WHEN false THEN ARRAY[NULL] ELSE ARRAY['{"a":1}'::jsonb] END)`).Scan(&nullArmJSON); err != nil {
		t.Fatalf("jsonb_build_object from CASE with ARRAY[NULL]: %v", err)
	}
	if nullArmJSON != `{"docs":[{"a":1}]}` {
		t.Fatalf("jsonb_build_object from CASE with ARRAY[NULL] = %q, want %q", nullArmJSON, `{"docs":[{"a":1}]}`)
	}

	// Enforce query memory budget during jsonb_build_object construction.
	tightConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn tight memory: %v", err)
	}
	defer func() { _ = tightConn.Close() }()
	var tightOut string
	if err := tightConn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('max_memory_bytes', '32', false)`).Scan(&tightOut); err != nil {
		t.Fatalf("set_config max_memory_bytes=32: %v", err)
	}
	if err := tightConn.QueryRowContext(context.Background(), `SELECT pg_catalog.jsonb_build_object('k', '0123456789012345678901234567890123456789')`).Scan(&tightOut); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("jsonb_build_object under tight MaxMemoryBytes err = %v, want ErrMemoryLimitExceeded", err)
	}

	// Direct database/sql autocommit failure rolls back setting mutations made during the statement.
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('application_name', 'stable-app', false)`).Scan(&appName); err != nil || appName != "stable-app" {
		t.Fatalf("set_config application_name stable-app = (%q, %v)", appName, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.jsonb_build_object(NULL, pg_catalog.set_config('application_name', 'leaked', false))`).Scan(&appName); err == nil {
		t.Fatalf("expected error from jsonb_build_object(NULL, set_config(...))")
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "stable-app" {
		t.Fatalf("post-failed-autocommit application_name = (%q, %v), want ('stable-app', nil)", appName, err)
	}

	// Autocommit set_config(..., true) applies for the remainder of the statement and then reverts.
	var localStmtVal string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting(pg_catalog.set_config('application_name', 'application_name', true))`).Scan(&localStmtVal); err != nil || localStmtVal != "application_name" {
		t.Fatalf("autocommit local set_config intra-statement = (%q, %v), want ('application_name', nil)", localStmtVal, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "stable-app" {
		t.Fatalf("post-autocommit-local application_name = (%q, %v), want ('stable-app', nil)", appName, err)
	}
	// Autocommit set_config('search_path', ..., true) applies for the remainder of the statement and then reverts.
	var prevSP, localSP, afterSP string
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('search_path')`).Scan(&prevSP); err != nil {
		t.Fatalf("current_setting search_path before local: %v", err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT CASE WHEN pg_catalog.set_config('search_path', 'app', true) = 'app' THEN pg_catalog.current_setting('search_path') END`).Scan(&localSP); err != nil || localSP != "app" {
		t.Fatalf("autocommit local search_path intra-statement = (%q, %v), want ('app', nil)", localSP, err)
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('search_path')`).Scan(&afterSP); err != nil || afterSP != prevSP {
		t.Fatalf("post-autocommit-local search_path = (%q, %v), want (%q, nil)", afterSP, err, prevSP)
	}

	// Prepared statement autocommit failure also rolls back setting mutations.
	stmtLeak, err := conn.PrepareContext(context.Background(), `SELECT pg_catalog.jsonb_build_object(NULL, pg_catalog.set_config('application_name', 'stmt-leaked', false))`)
	if err != nil {
		t.Fatalf("PrepareContext stmtLeak: %v", err)
	}
	defer func() { _ = stmtLeak.Close() }()
	if err := stmtLeak.QueryRowContext(context.Background()).Scan(&appName); err == nil {
		t.Fatalf("expected error from prepared jsonb_build_object(NULL, set_config(...))")
	}
	if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "stable-app" {
		t.Fatalf("post-failed-prepared application_name = (%q, %v), want ('stable-app', nil)", appName, err)
	}
	// Failing statement inside an explicit transaction also rolls back its own setting mutation.
	txFailStmt, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx txFailStmt: %v", err)
	}
	if err := txFailStmt.QueryRowContext(context.Background(), `SELECT pg_catalog.jsonb_build_object(NULL, pg_catalog.set_config('application_name', 'tx-bad', false))`).Scan(&appName); err == nil {
		_ = txFailStmt.Rollback()
		t.Fatalf("expected error from in-tx jsonb_build_object(NULL, set_config(...))")
	}
	if err := txFailStmt.QueryRowContext(context.Background(), `SELECT pg_catalog.current_setting('application_name')`).Scan(&appName); err != nil || appName != "stable-app" {
		_ = txFailStmt.Rollback()
		t.Fatalf("post-failed-in-tx-stmt application_name = (%q, %v), want ('stable-app', nil)", appName, err)
	}
	if err := txFailStmt.Rollback(); err != nil {
		t.Fatalf("Rollback txFailStmt: %v", err)
	}

	// Direct database/sql rejects isolation and unsupported txn mode mutation via set_config with SQLSTATE 0A000.
	for _, isoKey := range []string{
		"default_transaction_isolation",
		"transaction_isolation",
		"default_transaction_read_only",
		"transaction_read_only",
		"default_transaction_deferrable",
		"transaction_deferrable",
	} {
		val := "serializable"
		if isoKey != "default_transaction_isolation" && isoKey != "transaction_isolation" {
			val = "on"
		}
		if err := conn.QueryRowContext(context.Background(), `SELECT pg_catalog.set_config('`+isoKey+`', '`+val+`', false)`).Scan(&tightOut); err == nil {
			t.Fatalf("expected 0A000 error for set_config(%q, ...)", isoKey)
		} else {
			var sqlErr *tdbsql.SQLStateError
			if !errors.As(err, &sqlErr) || sqlErr.Code != "0A000" {
				t.Fatalf("expected SQLSTATE 0A000 for set_config(%q, ...), got %v", isoKey, err)
			}
		}
	}

	// bytea values serialize in PostgreSQL hex format with JSON-escaped backslash.
	var byteaJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('b', '\xff'::bytea)`).Scan(&byteaJSON); err != nil {
		t.Fatalf("jsonb_build_object from bytea: %v", err)
	}
	if byteaJSON != `{"b":"\\xff"}` {
		t.Fatalf("jsonb_build_object from bytea = %q, want %q", byteaJSON, `{"b":"\\xff"}`)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('\xff'::bytea, 1)`).Scan(&byteaJSON); err != nil {
		t.Fatalf("jsonb_build_object bytea key: %v", err)
	}
	if byteaJSON != `{"\\xff":1}` {
		t.Fatalf("jsonb_build_object bytea key = %q, want %q", byteaJSON, `{"\\xff":1}`)
	}

	// TIMESTAMP/TIMESTAMPTZ (query.KindDateTime) values serialize as UTC RFC3339Nano strings.
	var tsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('ts', '2026-01-02T03:04:05.123Z'::timestamptz)`).Scan(&tsJSON); err != nil {
		t.Fatalf("jsonb_build_object from timestamptz: %v", err)
	}
	if tsJSON != `{"ts":"2026-01-02T03:04:05.123Z"}` {
		t.Fatalf("jsonb_build_object from timestamptz = %q, want %q", tsJSON, `{"ts":"2026-01-02T03:04:05.123Z"}`)
	}

	// ARRAY_AGG over JSON-typed expressions preserves JSON element typing in jsonb_build_object.
	var aggDocsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', array_agg(pg_catalog.jsonb_build_object('a', id))) FROM jdocs_arr`).Scan(&aggDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from array_agg(jsonb_build_object): %v", err)
	}
	if aggDocsJSON != `{"docs":[{"a":1},{"a":2}]}` {
		t.Fatalf("jsonb_build_object from array_agg(jsonb_build_object) = %q, want %q", aggDocsJSON, `{"docs":[{"a":1},{"a":2}]}`)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', array_agg(docs[1])) FROM jdocs_arr`).Scan(&aggDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from array_agg(docs[1]): %v", err)
	}
	if aggDocsJSON != `{"docs":[{"a":1},[{"a":1}]]}` {
		t.Fatalf("jsonb_build_object from array_agg(docs[1]) = %q, want %q", aggDocsJSON, `{"docs":[{"a":1},[{"a":1}]]}`)
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', max(docs)) FROM jdocs_arr WHERE id = 1`).Scan(&aggDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from max(docs): %v", err)
	}
	if aggDocsJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from max(docs) = %q, want %q", aggDocsJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}

	// Native subquery projection preserves JSONB[] metadata.
	var subqDocsJSON string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', d.docs) FROM (SELECT docs FROM jdocs_arr WHERE id = 1) AS d`).Scan(&subqDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from subquery JSONB[]: %v", err)
	}
	if subqDocsJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from subquery JSONB[] = %q, want %q", subqDocsJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}
	// Computed subquery projection preserves JSONB[] metadata (CASE, COALESCE, NULLIF, ARRAY, etc.).
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', d.docs) FROM (SELECT CASE WHEN id = 1 THEN docs ELSE ARRAY[]::jsonb[] END AS docs FROM jdocs_arr WHERE id = 1) d`).Scan(&subqDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from computed subquery JSONB[]: %v", err)
	}
	if subqDocsJSON != `{"docs":[{"a":1},{"b":2}]}` {
		t.Fatalf("jsonb_build_object from computed subquery JSONB[] = %q, want %q", subqDocsJSON, `{"docs":[{"a":1},{"b":2}]}`)
	}
	// Subscripted JSONB[] element projected from a subquery is classified as scalar JSONB, not JSONB[].
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('doc', d.doc) FROM (SELECT docs[1] AS doc FROM jdocs_arr WHERE id = 1) d`).Scan(&subqDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from subquery docs[1]: %v", err)
	}
	if subqDocsJSON != `{"doc":{"a":1}}` {
		t.Fatalf("jsonb_build_object from subquery docs[1] = %q, want %q", subqDocsJSON, `{"doc":{"a":1}}`)
	}
	// CASE wrapping a subscripted JSONB[] element projected from a subquery is also scalar JSONB.
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('doc', d.doc) FROM (SELECT CASE WHEN id = 1 THEN docs[1] ELSE NULL END AS doc FROM jdocs_arr WHERE id = 1) d`).Scan(&subqDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from subquery CASE docs[1]: %v", err)
	}
	if subqDocsJSON != `{"doc":{"a":1}}` {
		t.Fatalf("jsonb_build_object from subquery CASE docs[1] = %q, want %q", subqDocsJSON, `{"doc":{"a":1}}`)
	}
	// CASE over JSONB array literals projected from a subquery keeps JSONB[] (not scalar JSONB).
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('docs', d.docs) FROM (SELECT CASE WHEN id = 1 THEN ARRAY['{}'::jsonb] ELSE ARRAY['{}'::jsonb] END AS docs FROM jdocs_arr WHERE id = 1) d`).Scan(&subqDocsJSON); err != nil {
		t.Fatalf("jsonb_build_object from subquery CASE ARRAY['{}'::jsonb]: %v", err)
	}
	if subqDocsJSON != `{"docs":[{}]}` {
		t.Fatalf("jsonb_build_object from subquery CASE ARRAY['{}'::jsonb] = %q, want %q", subqDocsJSON, `{"docs":[{}]}`)
	}
	var ignored string
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object('only_key')`).Scan(&ignored); err == nil {
		t.Fatalf("expected error for odd argument count")
	} else {
		var sqlErr *tdbsql.SQLStateError
		if !errors.As(err, &sqlErr) || sqlErr.Code != "22023" {
			t.Fatalf("expected SQLSTATE 22023 for odd args, got %v", err)
		}
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object(NULL, 1)`).Scan(&ignored); err == nil {
		t.Fatalf("expected error for NULL key")
	} else {
		var sqlErr *tdbsql.SQLStateError
		if !errors.As(err, &sqlErr) || sqlErr.Code != "22004" {
			t.Fatalf("expected SQLSTATE 22004 for NULL key, got %v", err)
		}
	}
	if err := db.QueryRow(`SELECT pg_catalog.jsonb_build_object(ARRAY['a'], 1)`).Scan(&ignored); err == nil {
		t.Fatalf("expected error for array key")
	} else {
		var sqlErr *tdbsql.SQLStateError
		if !errors.As(err, &sqlErr) || sqlErr.Code != "22023" {
			t.Fatalf("expected SQLSTATE 22023 for array key, got %v", err)
		}
	}
}

func TestPGCatalogJSONBBuildObject_WindowJSONBArray(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()

	for _, q := range []string{
		`CREATE TABLE jdocs_arr (id BIGINT PRIMARY KEY, docs JSONB[], doc JSONB)`,
		`INSERT INTO jdocs_arr (id, docs, doc) VALUES (1, ARRAY['{"a":1}'::jsonb, '{"b":2}'::jsonb], '{"k":"v"}'::jsonb)`,
		`INSERT INTO jdocs_arr (id, docs, doc) VALUES (2, ARRAY['{"c":3}'::jsonb], '{"m":9}'::jsonb)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// Deferred PRRT_kwDOWSOVKs7HESv5 from PR #840: window functions preserve JSONB[] and JSONB metadata.
	cases := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "FIRST_VALUE jsonb[]",
			sql:  `SELECT pg_catalog.jsonb_build_object('docs', FIRST_VALUE(docs) OVER (ORDER BY id)) FROM jdocs_arr ORDER BY id LIMIT 1`,
			want: `{"docs":[{"a":1},{"b":2}]}`,
		},
		{
			name: "LAST_VALUE jsonb[]",
			sql:  `SELECT pg_catalog.jsonb_build_object('docs', LAST_VALUE(docs) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) FROM jdocs_arr ORDER BY id LIMIT 1`,
			want: `{"docs":[{"c":3}]}`,
		},
		{
			name: "NTH_VALUE jsonb[]",
			sql:  `SELECT pg_catalog.jsonb_build_object('docs', NTH_VALUE(docs, 2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) FROM jdocs_arr ORDER BY id LIMIT 1`,
			want: `{"docs":[{"c":3}]}`,
		},
		{
			name: "LAG jsonb[]",
			sql:  `SELECT pg_catalog.jsonb_build_object('docs', LAG(docs) OVER (ORDER BY id)) FROM jdocs_arr ORDER BY id DESC LIMIT 1`,
			want: `{"docs":[{"a":1},{"b":2}]}`,
		},
		{
			name: "LEAD jsonb[]",
			sql:  `SELECT pg_catalog.jsonb_build_object('docs', LEAD(docs) OVER (ORDER BY id)) FROM jdocs_arr ORDER BY id LIMIT 1`,
			want: `{"docs":[{"c":3}]}`,
		},
		{
			name: "FIRST_VALUE scalar jsonb",
			sql:  `SELECT pg_catalog.jsonb_build_object('doc', FIRST_VALUE(doc) OVER (ORDER BY id)) FROM jdocs_arr ORDER BY id LIMIT 1`,
			want: `{"doc":{"k":"v"}}`,
		},
		{
			name: "heterogeneous literal array",
			sql:  `SELECT pg_catalog.jsonb_build_object('a', ARRAY['123', '{}'::jsonb])`,
			want: `{"a":["123",{}]}`,
		},
		{
			name: "subscript heterogeneous literal array [1]",
			sql:  `SELECT pg_catalog.jsonb_build_object('v', (ARRAY['123', '{}'::jsonb])[1])`,
			want: `{"v":"123"}`,
		},
		{
			name: "subscript heterogeneous literal array [2]",
			sql:  `SELECT pg_catalog.jsonb_build_object('v', (ARRAY['123', '{}'::jsonb])[2])`,
			want: `{"v":{}}`,
		},
	}
	for _, tc := range cases {
		var got string
		if err := db.QueryRow(tc.sql).Scan(&got); err != nil {
			t.Fatalf("%s (%s): %v", tc.name, tc.sql, err)
		}
		if got != tc.want {
			t.Fatalf("%s = %s, want %s", tc.name, got, tc.want)
		}
	}
}
