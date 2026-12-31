package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	tdbsql "treedb.dev/sql"
)

func openPGDDLTestDB(t *testing.T, opts ...tdbsql.Option) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	dir := t.TempDir()
	mgr, closeMgr := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr, opts...)
	return db, mgr, func() {
		_ = db.Close()
		closeMgr()
	}
}

func TestPGDDLColumnTypesCreateAndAlter(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()

	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		CREATE TABLE pg_types_tbl (
			id SERIAL PRIMARY KEY,
			sm SMALLSERIAL,
			bg BIGSERIAL,
			price NUMERIC(10, 2),
			qty NUMERIC(5),
			ratio DECIMAL(8, 3),
			raw_num NUMERIC,
			d DATE,
			ts TIMESTAMP,
			ts_p TIMESTAMP(6),
			ts_wtz TIMESTAMP WITH TIME ZONE,
			ts_p_wtz TIMESTAMP(3) WITH TIME ZONE,
			ts_wotz TIMESTAMP WITHOUT TIME ZONE,
			tstz TIMESTAMPTZ,
			tstz_p TIMESTAMPTZ(6),
			nm NAME,
			o OID,
			bin BYTEA
		)
	`)
	if err != nil {
		t.Fatalf("CREATE TABLE pg_types_tbl: %v", err)
	}

	_, err = db.ExecContext(ctx, `
		INSERT INTO pg_types_tbl (price, qty, ratio, raw_num, d, ts, ts_p, ts_wtz, ts_p_wtz, ts_wotz, tstz, tstz_p, nm, o, bin)
		VALUES (19.95, 42, 0.125, 3.5, '2026-12-07', '2026-12-07 01:02:03', '2026-12-07 01:02:03.123456',
		        '2026-12-07 01:02:03+00', '2026-12-07 01:02:03.123+00', '2026-12-07 01:02:03',
		        '2026-12-07T01:02:03Z', '2026-12-07T01:02:03.654321Z', 'pg_catalog', 16384, '\xdeadbeef')
	`)
	if err != nil {
		t.Fatalf("INSERT pg_types_tbl: %v", err)
	}

	var (
		id, sm, bg, o                     int64
		price, qty, ratio, rawNum         float64
		d, ts, tsP, tsWTZ, tsPWTZ, tsWOTZ string
		tstz, tstzP, nm                   string
		bin                               []byte
	)
	err = db.QueryRowContext(ctx, `
		SELECT id, sm, bg, price, qty, ratio, raw_num, d, ts, ts_p, ts_wtz, ts_p_wtz, ts_wotz, tstz, tstz_p, nm, o, bin
		FROM pg_types_tbl
	`).Scan(&id, &sm, &bg, &price, &qty, &ratio, &rawNum, &d, &ts, &tsP, &tsWTZ, &tsPWTZ, &tsWOTZ, &tstz, &tstzP, &nm, &o, &bin)
	if err != nil {
		t.Fatalf("SELECT pg_types_tbl: %v", err)
	}
	if id != 1 || sm != 1 || bg != 1 {
		t.Fatalf("serial columns = (%d, %d, %d), want (1, 1, 1)", id, sm, bg)
	}
	if price != 19.95 || qty != 42 || ratio != 0.125 || rawNum != 3.5 {
		t.Fatalf("numeric columns = (%v, %v, %v, %v)", price, qty, ratio, rawNum)
	}
	if d != "2026-12-07" || nm != "pg_catalog" || o != 16384 {
		t.Fatalf("date/name/oid = (%q, %q, %d)", d, nm, o)
	}
	if !bytes.Equal(bin, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Fatalf("bytea = %x, want deadbeef", bin)
	}

	// ALTER TABLE ADD COLUMN with PG column types including SERIAL backfill.
	for _, ddl := range []string{
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_num NUMERIC(12, 4)",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_date DATE",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_tz TIMESTAMP WITH TIME ZONE",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_name NAME",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_oid OID",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_bin BYTEA",
		"ALTER TABLE pg_types_tbl ADD COLUMN extra_seq SERIAL",
	} {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	var extraSeq int64
	if err := db.QueryRowContext(ctx, "SELECT extra_seq FROM pg_types_tbl WHERE id = 1").Scan(&extraSeq); err != nil {
		t.Fatalf("SELECT extra_seq: %v", err)
	}
	if extraSeq != 1 {
		t.Fatalf("backfilled extra_seq = %d, want 1", extraSeq)
	}
}

func TestPGSerialAutoIncrementExplicitAndReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Session 1: create, insert omitted, explicit, DEFAULT, multi-row.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		if _, err := db.ExecContext(ctx, "CREATE TABLE items (id SERIAL PRIMARY KEY, label TEXT NOT NULL)"); err != nil {
			t.Fatalf("CREATE TABLE items: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO items (label) VALUES ('a'), ('b')"); err != nil {
			t.Fatalf("INSERT omitted: %v", err)
		}
		// Explicit value higher than sequence must be preserved and advance sequence.
		if _, err := db.ExecContext(ctx, "INSERT INTO items (id, label) VALUES (10, 'explicit')"); err != nil {
			t.Fatalf("INSERT explicit: %v", err)
		}
		// Next omitted insert must advance to 11.
		if _, err := db.ExecContext(ctx, "INSERT INTO items (label) VALUES ('after_explicit')"); err != nil {
			t.Fatalf("INSERT after explicit: %v", err)
		}
		// Positional DEFAULT must advance to 12.
		if _, err := db.ExecContext(ctx, "INSERT INTO items VALUES (DEFAULT, 'via_default')"); err != nil {
			t.Fatalf("INSERT DEFAULT: %v", err)
		}
		// Explicit NULL must fail closed.
		if _, err := db.ExecContext(ctx, "INSERT INTO items (id, label) VALUES (NULL, 'bad')"); err == nil {
			t.Fatalf("expected NOT NULL failure for explicit NULL in SERIAL column")
		}

		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 2: reopen and verify sequence continues at 13.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		if _, err := db.ExecContext(ctx, "INSERT INTO items (label) VALUES ('after_reopen')"); err != nil {
			t.Fatalf("INSERT after reopen: %v", err)
		}

		rows, err := db.QueryContext(ctx, "SELECT id, label FROM items ORDER BY id ASC")
		if err != nil {
			t.Fatalf("SELECT items: %v", err)
		}
		defer rows.Close()

		type rec struct {
			id    int64
			label string
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.id, &r.label); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			got = append(got, r)
		}
		wantPrefix := []rec{
			{1, "a"},
			{2, "b"},
			{10, "explicit"},
			{11, "after_explicit"},
			{12, "via_default"},
		}
		if len(got) != len(wantPrefix)+1 {
			t.Fatalf("got %v, want %d rows", got, len(wantPrefix)+1)
		}
		for i := range wantPrefix {
			if got[i] != wantPrefix[i] {
				t.Fatalf("row[%d] = %v, want %v", i, got[i], wantPrefix[i])
			}
		}
		reopenRow := got[len(wantPrefix)]
		if reopenRow.label != "after_reopen" || reopenRow.id < 13 || reopenRow.id > 12+65536 {
			t.Fatalf("row[%d] = %v, want label=after_reopen and 13 <= id <= %d", len(wantPrefix), reopenRow, 12+65536)
		}

		// TRUNCATE resets sequence back to 1.
		if _, err := db.ExecContext(ctx, "TRUNCATE TABLE items"); err != nil {
			t.Fatalf("TRUNCATE: %v", err)
		}
		var nextID int64
		if err := db.QueryRowContext(ctx, "INSERT INTO items (label) VALUES ('fresh') RETURNING id").Scan(&nextID); err != nil {
			t.Fatalf("INSERT after TRUNCATE: %v", err)
		}
		if nextID != 1 {
			t.Fatalf("id after TRUNCATE = %d, want 1", nextID)
		}
	}
}

func TestPGSerialFailClosedConstraints(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	badDDLs := []string{
		"CREATE TABLE bad_col (id SERIAL, name TEXT) ENGINE = column",
		"CREATE TABLE bad_hyb (id SERIAL, name TEXT) ENGINE = hybrid WITH (document_format = 'json')",
		"CREATE TABLE bad_null (id SERIAL NULL, name TEXT)",
		"CREATE TABLE bad_doc_null (id SERIAL NULL, name TEXT) ENGINE = document",
		"CREATE TABLE bad_num (x NUMERIC(0, 2))",
		"CREATE TABLE bad_num2 (x NUMERIC(10, -1))",
		"CREATE TABLE bad_int_param (x INT(10))",
	}
	for _, ddl := range badDDLs {
		if _, err := db.ExecContext(ctx, ddl); err == nil {
			t.Fatalf("expected error for %q, got nil", ddl)
		}
	}

	// Document table CREATE and empty-table ALTER TABLE with SERIAL/BIGSERIAL now persist DocumentConstraints.
	dir := t.TempDir()
	mgr1, cleanup1 := openNonWALBackendTestManager(t, dir)
	db1 := tdbsql.OpenDB(mgr1)
	if _, err := db1.ExecContext(ctx, "CREATE TABLE doc_ser (id BIGSERIAL PRIMARY KEY, name TEXT NOT NULL) ENGINE = document"); err != nil {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("CREATE TABLE doc_ser: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "CREATE TABLE doc_t (name TEXT NOT NULL) ENGINE = document"); err != nil {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("CREATE TABLE doc_t: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "ALTER TABLE doc_t ADD COLUMN id SERIAL"); err != nil {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("ALTER TABLE doc_t ADD COLUMN id SERIAL: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "CREATE TABLE doc_s ENGINE = document"); err != nil {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("CREATE TABLE doc_s: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "ALTER TABLE doc_s ADD COLUMN id SERIAL"); err != nil {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("ALTER TABLE doc_s ADD COLUMN id SERIAL: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "CREATE TABLE doc_plain (name TEXT) ENGINE = document"); err != nil {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("CREATE TABLE doc_plain: %v", err)
	}
	if _, err := db1.ExecContext(ctx, "ALTER TABLE doc_plain ADD COLUMN id SERIAL"); err == nil || !strings.Contains(err.Error(), "document_constraints") {
		_ = db1.Close()
		cleanup1()
		t.Fatalf("expected document_constraints rejection adding SERIAL to unconstrained doc_plain, got %v", err)
	}
	if err := db1.Close(); err != nil {
		cleanup1()
		t.Fatalf("db1.Close: %v", err)
	}
	cleanup1()

	mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
	defer cleanup2()
	serCol, err := mgr2.OpenCollection("doc_ser")
	if err != nil {
		t.Fatalf("OpenCollection doc_ser: %v", err)
	}
	serDC := serCol.Meta().Options.DocumentConstraints
	if serDC == nil || !serDC.OrderedPrimaryKeyIDs || len(serDC.Columns) != 2 || !serDC.Columns[0].AutoIncrement || !serDC.Columns[0].PrimaryKey || !serDC.Columns[0].NotNull {
		t.Fatalf("unexpected doc_ser DocumentConstraints after reopen: %+v", serDC)
	}
	tCol, err := mgr2.OpenCollection("doc_t")
	if err != nil {
		t.Fatalf("OpenCollection doc_t: %v", err)
	}
	tDC := tCol.Meta().Options.DocumentConstraints
	if tDC == nil || len(tDC.Columns) != 2 || tDC.Columns[1].Name != "id" || !tDC.Columns[1].AutoIncrement || !tDC.Columns[1].NotNull || tDC.Columns[1].Type != collections.RowColInt64 {
		t.Fatalf("unexpected doc_t DocumentConstraints after reopen: %+v", tDC)
	}
	sCol, err := mgr2.OpenCollection("doc_s")
	if err != nil {
		t.Fatalf("OpenCollection doc_s: %v", err)
	}
	sDC := sCol.Meta().Options.DocumentConstraints
	if sDC == nil || len(sDC.Columns) != 1 || sDC.Columns[0].Name != "id" || !sDC.Columns[0].AutoIncrement || !sDC.Columns[0].NotNull || sDC.Columns[0].Type != collections.RowColInt64 {
		t.Fatalf("unexpected doc_s DocumentConstraints after reopen: %+v", sDC)
	}
}

func TestTableShorthand(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE t_short (id SERIAL PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE t_short: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t_short (name) VALUES ('alice'), ('bob')"); err != nil {
		t.Fatalf("INSERT t_short: %v", err)
	}

	checkTableQuery := func(q string) {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var names []string
		for rows.Next() {
			var id int64
			var name string
			if err := rows.Scan(&id, &name); err != nil {
				t.Fatalf("%s scan: %v", q, err)
			}
			names = append(names, name)
		}
		if len(names) != 2 || names[0] != "alice" || names[1] != "bob" {
			t.Fatalf("%s got %v, want [alice bob]", q, names)
		}
	}

	checkTableQuery("TABLE t_short")
	checkTableQuery("TABLE public.t_short")

	// Schema-qualified TABLE s.t
	if _, err := db.ExecContext(ctx, "CREATE TABLE myschema.items (id INT PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE myschema.items: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO myschema.items (id, v) VALUES (1, 'ok')"); err != nil {
		t.Fatalf("INSERT myschema.items: %v", err)
	}
	rows, err := db.QueryContext(ctx, "TABLE myschema.items")
	if err != nil {
		t.Fatalf("TABLE myschema.items: %v", err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id, docStr string
		if err := rows.Scan(&id, &docStr); err != nil {
			t.Fatalf("scan myschema.items: %v", err)
		}
		count++
	}
	if count != 1 {
		t.Fatalf("TABLE myschema.items count = %d, want 1", count)
	}

	// CTE + TABLE shorthand
	var copied int64
	if err := db.QueryRowContext(ctx, "WITH c AS (TABLE t_short) SELECT COUNT(*) FROM c").Scan(&copied); err != nil {
		t.Fatalf("WITH c AS (TABLE t_short): %v", err)
	}
	if copied != 2 {
		t.Fatalf("CTE TABLE count = %d, want 2", copied)
	}
}

func TestPGSerialPersistedHighWaterMarkAcrossDeleteAndReopen(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Session 1: generate IDs 1 and 2, then delete all rows.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		if _, err := db.ExecContext(ctx, "CREATE TABLE seq_del (id SERIAL PRIMARY KEY, name TEXT)"); err != nil {
			t.Fatalf("CREATE TABLE seq_del: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO seq_del (name) VALUES ('a'), ('b')"); err != nil {
			t.Fatalf("INSERT seq_del: %v", err)
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM seq_del"); err != nil {
			t.Fatalf("DELETE seq_del: %v", err)
		}

		// SHOW TABLES must hide internal sequence collection.
		tables, err := tdbsql.ListTables(ctx, mgr)
		if err != nil {
			t.Fatalf("ListTables: %v", err)
		}
		for _, tbl := range tables {
			if tbl.Name == "_treedb_sql_sequences" {
				t.Fatalf("internal sequence collection leaked into ListTables")
			}
		}

		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 2: reopen and verify next generated SERIAL ID is 3 (not 1).
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		var nextID int64
		if err := db.QueryRowContext(ctx, "INSERT INTO seq_del (name) VALUES ('after_delete_reopen') RETURNING id").Scan(&nextID); err != nil {
			t.Fatalf("INSERT after delete+reopen: %v", err)
		}
		if nextID < 3 || nextID > 2+65536 {
			t.Fatalf("next SERIAL id after delete+reopen = %d, want in [3, %d]", nextID, 2+65536)
		}

		// TRUNCATE resets persisted high-water mark as well.
		if _, err := db.ExecContext(ctx, "TRUNCATE TABLE seq_del"); err != nil {
			t.Fatalf("TRUNCATE seq_del: %v", err)
		}
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Session 3: reopen after TRUNCATE and verify next ID starts at 1.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 3: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		var nextID int64
		if err := db.QueryRowContext(ctx, "INSERT INTO seq_del (name) VALUES ('after_truncate_reopen') RETURNING id").Scan(&nextID); err != nil {
			t.Fatalf("INSERT after truncate+reopen: %v", err)
		}
		if nextID != 1 {
			t.Fatalf("next SERIAL id after truncate+reopen = %d, want 1", nextID)
		}
	}
}

func TestPGSerialAddSecondSerialPreservesExistingCounter(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 1: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)

		if _, err := db.ExecContext(ctx, "CREATE TABLE multi_seq (id SERIAL PRIMARY KEY, name TEXT)"); err != nil {
			t.Fatalf("CREATE TABLE multi_seq: %v", err)
		}
		if _, err := db.ExecContext(ctx, "INSERT INTO multi_seq (name) VALUES ('r1'), ('r2'), ('r3')"); err != nil {
			t.Fatalf("INSERT multi_seq: %v", err)
		}
		if _, err := db.ExecContext(ctx, "DELETE FROM multi_seq WHERE id >= 2"); err != nil {
			t.Fatalf("DELETE multi_seq: %v", err)
		}
		if _, err := db.ExecContext(ctx, "ALTER TABLE multi_seq ADD COLUMN other SERIAL"); err != nil {
			t.Fatalf("ALTER TABLE ADD COLUMN other SERIAL: %v", err)
		}
		var id, other int64
		if err := db.QueryRowContext(ctx, "INSERT INTO multi_seq (name) VALUES ('r4') RETURNING id, other").Scan(&id, &other); err != nil {
			t.Fatalf("INSERT after ALTER: %v", err)
		}
		if id != 4 || other != 2 {
			t.Fatalf("got (id=%d, other=%d), want (4, 2)", id, other)
		}
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}

	// Reopen and verify both counters persisted independently.
	{
		d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("open backend 2: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		db := tdbsql.OpenDB(mgr)
		defer func() {
			_ = db.Close()
			_ = mgr.Close()
			_ = d.Close()
		}()

		var id, other int64
		if err := db.QueryRowContext(ctx, "INSERT INTO multi_seq (name) VALUES ('r5') RETURNING id, other").Scan(&id, &other); err != nil {
			t.Fatalf("INSERT after reopen: %v", err)
		}
		if id < 5 || id > 4+65536 || other < 3 || other > 2+65536 || id == other {
			t.Fatalf("after reopen got (id=%d, other=%d), want id in [5, %d], other in [3, %d], id != other", id, other, 4+65536, 2+65536)
		}
	}
}

func TestPGSerialUnsignedRowColUint64AutoIncrement(t *testing.T) {
	db, mgr, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	meta := collections.CollectionMeta{
		Name: "u64_seq_tbl",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColUint64, Nullable: false, PrimaryKey: true, AutoIncrement: true},
					{Name: "name", Type: collections.RowColString, Nullable: true},
				},
				OrderedPrimaryKeyIDs: true,
			},
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}

	var id1, id2, id3 int64
	if err := db.QueryRowContext(ctx, "INSERT INTO u64_seq_tbl (name) VALUES ('a') RETURNING id").Scan(&id1); err != nil {
		t.Fatalf("INSERT omitted 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, "INSERT INTO u64_seq_tbl (id, name) VALUES (10, 'b') RETURNING id").Scan(&id2); err != nil {
		t.Fatalf("INSERT explicit 10: %v", err)
	}
	if err := db.QueryRowContext(ctx, "INSERT INTO u64_seq_tbl (name) VALUES ('c') RETURNING id").Scan(&id3); err != nil {
		t.Fatalf("INSERT omitted 3: %v", err)
	}
	if id1 != 1 || id2 != 10 || id3 != 11 {
		t.Fatalf("u64 auto-increment ids = (%d, %d, %d), want (1, 10, 11)", id1, id2, id3)
	}
}

func TestPGSerialTempTableCleanupResetsSequence(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	// Create a TEMP SERIAL table on a pinned connection, issue ID 1, then close the connection.
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	if _, err := conn.ExecContext(ctx, "CREATE TEMP TABLE tmp_seq_reuse (id SERIAL PRIMARY KEY, v TEXT)"); err != nil {
		_ = conn.Close()
		t.Fatalf("CREATE TEMP TABLE: %v", err)
	}
	var tmpID int64
	if err := conn.QueryRowContext(ctx, "INSERT INTO tmp_seq_reuse (v) VALUES ('temp') RETURNING id").Scan(&tmpID); err != nil {
		_ = conn.Close()
		t.Fatalf("INSERT TEMP: %v", err)
	}
	if tmpID != 1 {
		_ = conn.Close()
		t.Fatalf("temp id = %d, want 1", tmpID)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("conn.Close: %v", err)
	}

	// Create a permanent table with the same name; its sequence must start fresh at 1.
	if _, err := db.ExecContext(ctx, "CREATE TABLE tmp_seq_reuse (id SERIAL PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatalf("CREATE permanent table: %v", err)
	}
	var permID int64
	if err := db.QueryRowContext(ctx, "INSERT INTO tmp_seq_reuse (v) VALUES ('perm') RETURNING id").Scan(&permID); err != nil {
		t.Fatalf("INSERT permanent: %v", err)
	}
	if permID != 1 {
		t.Fatalf("permanent id after temp-table cleanup = %d, want 1", permID)
	}
}

func TestTableShorthandInSubqueries(t *testing.T) {
	db, _, cleanup := openPGDDLTestDB(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, "CREATE TABLE t_sub (id INT PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE t_sub: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t_sub (id, name) VALUES (1, 'a'), (2, 'b')"); err != nil {
		t.Fatalf("INSERT t_sub: %v", err)
	}

	// Derived table: SELECT * FROM (TABLE t_sub) AS x
	var cnt int64
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM (TABLE t_sub) AS x").Scan(&cnt); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM (TABLE t_sub) AS x: %v", err)
	}
	if cnt != 2 {
		t.Fatalf("derived TABLE count = %d, want 2", cnt)
	}

	// EXISTS (TABLE t_sub)
	var exists bool
	if err := db.QueryRowContext(ctx, "SELECT EXISTS (TABLE t_sub)").Scan(&exists); err != nil {
		t.Fatalf("SELECT EXISTS (TABLE t_sub): %v", err)
	}
	if !exists {
		t.Fatalf("EXISTS (TABLE t_sub) = false, want true")
	}

	// Parenthesized (TABLE t_sub) ORDER BY ... LIMIT 1
	rows, err := db.QueryContext(ctx, "(TABLE t_sub) ORDER BY id DESC LIMIT 1")
	if err != nil {
		t.Fatalf("(TABLE t_sub) ORDER BY id DESC LIMIT 1: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("expected 1 row from (TABLE t_sub) ORDER BY id DESC LIMIT 1")
	}

	// Direct TABLE t_sub ORDER BY ... LIMIT ... OFFSET ... (unparenthesized)
	rows2, err := db.QueryContext(ctx, "TABLE t_sub ORDER BY id DESC LIMIT $1 OFFSET $2", 1, 1)
	if err != nil {
		t.Fatalf("TABLE t_sub ORDER BY id DESC LIMIT $1 OFFSET $2: %v", err)
	}
	defer rows2.Close()
	if !rows2.Next() {
		t.Fatalf("expected 1 row from TABLE t_sub ORDER BY id DESC LIMIT $1 OFFSET $2")
	}
	var id int64
	var name string
	if err := rows2.Scan(&id, &name); err != nil {
		t.Fatalf("Scan TABLE ORDER BY LIMIT OFFSET: %v", err)
	}
	if name != "a" {
		t.Fatalf("TABLE ORDER BY id DESC LIMIT 1 OFFSET 1 got name=%v, want 'a'", name)
	}
	if rows2.Next() {
		t.Fatalf("expected only 1 row from LIMIT 1")
	}

	// WITH cte AS (...) TABLE cte
	var cteID int64
	if err := db.QueryRowContext(ctx, "WITH x AS (SELECT 1 AS id) TABLE x").Scan(&cteID); err != nil {
		t.Fatalf("WITH x AS (SELECT 1 AS id) TABLE x: %v", err)
	}
	if cteID != 1 {
		t.Fatalf("WITH ... TABLE x got %d, want 1", cteID)
	}
}

func TestPGDDLUUIDColumnType(t *testing.T) {
	db, mgr, cleanup := openPGDDLTestDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_uuid" ("id" UUID NOT NULL PRIMARY KEY, "email" TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE t_uuid: %v", err)
	}

	const upperID = "550E8400-E29B-41D4-A716-446655440000"
	const lowerID = "550e8400-e29b-41d4-a716-446655440000"
	const upperOwner = "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"
	const lowerOwner = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"

	if _, err := db.ExecContext(ctx, `INSERT INTO "t_uuid" ("id", "email") VALUES ($1, $2)`, upperID, "alice@example.com"); err != nil {
		t.Fatalf("INSERT valid uppercase uuid: %v", err)
	}

	var gotID, gotEmail string
	if err := db.QueryRowContext(ctx, `SELECT "id", "email" FROM "t_uuid"`).Scan(&gotID, &gotEmail); err != nil {
		t.Fatalf("SELECT t_uuid: %v", err)
	}
	if gotID != lowerID || gotEmail != "alice@example.com" {
		t.Fatalf("SELECT got (%q, %q), want (%q, %q)", gotID, gotEmail, lowerID, "alice@example.com")
	}

	assertInvalidUUID := func(label string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected SQLSTATE 22P02 error, got nil", label)
		}
		var stateErr *tdbsql.SQLStateError
		if !errors.As(err, &stateErr) || stateErr.Code != "22P02" {
			t.Fatalf("%s: expected SQLSTATE 22P02, got %T: %v", label, err, err)
		}
	}

	_, err := db.ExecContext(ctx, `INSERT INTO "t_uuid" ("id", "email") VALUES ('not-a-uuid', 'bad@example.com')`)
	assertInvalidUUID("INSERT invalid uuid literal", err)

	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_uuid" ADD COLUMN owner_id uuid`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN owner_id uuid: %v", err)
	}

	col, err := mgr.OpenCollection("t_uuid")
	if err != nil {
		t.Fatalf("OpenCollection(t_uuid): %v", err)
	}
	info := col.Meta()
	if info.Options.RowSchema == nil || len(info.Options.RowSchema.Columns) != 3 {
		t.Fatalf("unexpected row schema: %+v", info.Options.RowSchema)
	}
	if info.Options.RowSchema.Columns[0].DeclaredType != "UUID" || info.Options.RowSchema.Columns[2].DeclaredType != "UUID" {
		t.Fatalf("declared types = (%q, %q), want (UUID, UUID)",
			info.Options.RowSchema.Columns[0].DeclaredType, info.Options.RowSchema.Columns[2].DeclaredType)
	}

	if _, err := db.ExecContext(ctx, `UPDATE "t_uuid" SET owner_id = $1 WHERE id = $2`, upperOwner, lowerID); err != nil {
		t.Fatalf("UPDATE valid uppercase owner_id: %v", err)
	}
	var gotOwner string
	if err := db.QueryRowContext(ctx, `SELECT owner_id FROM "t_uuid" WHERE id = $1`, lowerID).Scan(&gotOwner); err != nil {
		t.Fatalf("SELECT owner_id: %v", err)
	}
	if gotOwner != lowerOwner {
		t.Fatalf("owner_id = %q, want %q", gotOwner, lowerOwner)
	}

	_, err = db.ExecContext(ctx, `UPDATE "t_uuid" SET owner_id = 'zzz' WHERE id = $1`, lowerID)
	assertInvalidUUID("UPDATE invalid owner_id", err)

	showDDL := tdbsql.FormatShowCreateTable(info)
	if !strings.Contains(showDDL, `id UUID`) || !strings.Contains(showDDL, `owner_id UUID`) {
		t.Fatalf("SHOW CREATE TABLE missing UUID type: %s", showDDL)
	}

	// Regression 1: uppercase, compact, and braced UUID spellings match canonical
	// lowercase stored UUIDs in SELECT, UPDATE, and DELETE predicates.
	const compactID = "550e8400e29b41d4a716446655440000"
	const bracedID = "{550E8400-E29B-41D4-A716-446655440000}"
	for _, spelling := range []string{upperID, compactID, bracedID} {
		var email string
		if err := db.QueryRowContext(ctx, `SELECT "email" FROM "t_uuid" WHERE "id" = '`+spelling+`'`).Scan(&email); err != nil {
			t.Fatalf("SELECT literal %q: %v", spelling, err)
		}
		if email != "alice@example.com" {
			t.Fatalf("SELECT literal %q got email=%q, want alice@example.com", spelling, email)
		}
		if err := db.QueryRowContext(ctx, `SELECT "email" FROM "t_uuid" WHERE "id" = $1`, spelling).Scan(&email); err != nil {
			t.Fatalf("SELECT param %q: %v", spelling, err)
		}
		if email != "alice@example.com" {
			t.Fatalf("SELECT param %q got email=%q, want alice@example.com", spelling, email)
		}
	}
	if _, err := db.ExecContext(ctx, `UPDATE "t_uuid" SET "email" = 'updated@example.com' WHERE "id" = '`+compactID+`'`); err != nil {
		t.Fatalf("UPDATE compact uuid literal: %v", err)
	}
	var updatedEmail string
	if err := db.QueryRowContext(ctx, `SELECT "email" FROM "t_uuid" WHERE "id" = '`+bracedID+`'`).Scan(&updatedEmail); err != nil {
		t.Fatalf("SELECT after UPDATE with braced uuid literal: %v", err)
	}
	if updatedEmail != "updated@example.com" {
		t.Fatalf("updated email = %q, want updated@example.com", updatedEmail)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM "t_uuid" WHERE "id" = '`+upperID+`'`); err != nil {
		t.Fatalf("DELETE uppercase uuid literal: %v", err)
	}
	var remaining int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid"`).Scan(&remaining); err != nil {
		t.Fatalf("COUNT after DELETE: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("remaining rows after DELETE = %d, want 0", remaining)
	}

	// Regression 2: omitted and DEFAULT _id UUID generate canonical UUIDv4.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_auto_uuid" ("_id" UUID, "email" TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE t_auto_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_auto_uuid" ("email") VALUES ('omit@example.com')`); err != nil {
		t.Fatalf("INSERT omitted _id UUID: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_auto_uuid" ("_id", "email") VALUES (DEFAULT, 'def@example.com')`); err != nil {
		t.Fatalf("INSERT DEFAULT _id UUID: %v", err)
	}
	rows, err := db.QueryContext(ctx, `SELECT "_id" FROM "t_auto_uuid"`)
	if err != nil {
		t.Fatalf("SELECT t_auto_uuid: %v", err)
	}
	defer rows.Close()
	autoCount := 0
	for rows.Next() {
		var autoID string
		if err := rows.Scan(&autoID); err != nil {
			t.Fatalf("Scan auto _id: %v", err)
		}
		if len(autoID) != 36 || autoID[14] != '4' || !strings.ContainsRune("89ab", rune(autoID[19])) || autoID != strings.ToLower(autoID) {
			t.Fatalf("generated _id = %q, want canonical lowercase UUIDv4", autoID)
		}
		autoCount++
	}
	if autoCount != 2 {
		t.Fatalf("auto uuid rows = %d, want 2", autoCount)
	}

	// Regression 3: temporal defaults are rejected on UUID columns.
	for _, expr := range []string{"CURRENT_DATE", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "NOW()"} {
		ddl := `CREATE TABLE "t_bad_uuid_def" ("id" UUID DEFAULT ` + expr + `)`
		if _, err := db.ExecContext(ctx, ddl); err == nil {
			t.Fatalf("expected error for %s", ddl)
		}
	}

	// Regression 4: pg_attribute & information_schema.columns report UUID (OID 2950).
	var attrTypID int64
	if err := db.QueryRowContext(ctx, `SELECT a.atttypid FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 't_auto_uuid' AND a.attname = '_id'`).Scan(&attrTypID); err != nil {
		t.Fatalf("pg_attribute atttypid for UUID col: %v", err)
	}
	if attrTypID != 2950 {
		t.Fatalf("pg_attribute.atttypid = %d, want 2950", attrTypID)
	}
	var dataType, udtName string
	if err := db.QueryRowContext(ctx, `SELECT data_type, udt_name FROM information_schema.columns WHERE table_name = 't_auto_uuid' AND column_name = '_id'`).Scan(&dataType, &udtName); err != nil {
		t.Fatalf("information_schema.columns for UUID col: %v", err)
	}
	if dataType != "uuid" || udtName != "uuid" {
		t.Fatalf("information_schema = (%q, %q), want (uuid, uuid)", dataType, udtName)
	}

	// Regression 5: invalid UUID literal in comparisons (<>, <, >) returns 22P02
	// instead of silently passing through (which would match every row on <>).
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_uuid_cmp" ("id" INT PRIMARY KEY, "u" UUID NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE t_uuid_cmp: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_uuid_cmp" ("id", "u") VALUES (1, '`+lowerID+`')`); err != nil {
		t.Fatalf("INSERT t_uuid_cmp: %v", err)
	}
	for _, op := range []string{"<>", "<", ">"} {
		_, err := db.ExecContext(ctx, `DELETE FROM "t_uuid_cmp" WHERE "u" `+op+` 'bad'`)
		assertInvalidUUID("DELETE with "+op+" invalid uuid", err)
	}
	var cmpCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp"`).Scan(&cmpCount); err != nil {
		t.Fatalf("COUNT t_uuid_cmp: %v", err)
	}
	if cmpCount != 1 {
		t.Fatalf("t_uuid_cmp count after rejected DELETEs = %d, want 1", cmpCount)
	}

	// Regression 6: IN / NOT IN normalize uppercase, compact, and braced UUID literals.
	for _, spelling := range []string{upperID, compactID, bracedID} {
		var cnt int64
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE "u" IN ('`+spelling+`')`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT IN %q: %v", spelling, err)
		}
		if cnt != 1 {
			t.Fatalf("SELECT IN %q count = %d, want 1", spelling, cnt)
		}
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE "u" NOT IN ('`+spelling+`')`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT NOT IN %q: %v", spelling, err)
		}
		if cnt != 0 {
			t.Fatalf("SELECT NOT IN %q count = %d, want 0", spelling, cnt)
		}
	}
	var badInCnt int64
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE "u" IN ('bad')`).Scan(&badInCnt)
	assertInvalidUUID("SELECT IN invalid uuid", err)

	// Regression 7: ALTER TABLE ... ALTER COLUMN ... TYPE UUID validates & canonicalizes
	// both implicit casts and USING expressions (rejecting malformed values with 22P02).
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_alter_uuid_ok" ("id" INT PRIMARY KEY, "u" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_alter_uuid_ok: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_alter_uuid_ok" ("id", "u") VALUES (1, '`+upperID+`')`); err != nil {
		t.Fatalf("INSERT t_alter_uuid_ok: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_alter_uuid_ok" ALTER COLUMN "u" TYPE UUID`); err != nil {
		t.Fatalf("ALTER COLUMN u TYPE UUID (valid uppercase): %v", err)
	}
	var alteredUUID string
	if err := db.QueryRowContext(ctx, `SELECT "u" FROM "t_alter_uuid_ok" WHERE "id" = 1`).Scan(&alteredUUID); err != nil {
		t.Fatalf("SELECT t_alter_uuid_ok: %v", err)
	}
	if alteredUUID != lowerID {
		t.Fatalf("altered uuid = %q, want %q", alteredUUID, lowerID)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_alter_uuid_bad" ("id" INT PRIMARY KEY, "u" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_alter_uuid_bad: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_alter_uuid_bad" ("id", "u") VALUES (1, 'bad')`); err != nil {
		t.Fatalf("INSERT t_alter_uuid_bad: %v", err)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_alter_uuid_bad" ALTER COLUMN "u" TYPE UUID`)
	assertInvalidUUID("ALTER COLUMN TYPE UUID implicit invalid", err)
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_alter_uuid_bad" ALTER COLUMN "u" TYPE UUID USING "u"`)
	assertInvalidUUID("ALTER COLUMN TYPE UUID USING invalid", err)

	// Regression 8: ALTER TABLE ... ADD COLUMN _id UUID rejects non-UUID existing IDs (22P02).
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_add_bad_id" ("email" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_add_bad_id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_add_bad_id" ("email") VALUES ('a@example.com')`); err != nil {
		t.Fatalf("INSERT t_add_bad_id: %v", err)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_add_bad_id" ADD COLUMN "_id" UUID`)
	assertInvalidUUID("ALTER TABLE ADD COLUMN _id UUID with non-UUID row", err)

	// Regression 9: ALTER TABLE ... ALTER COLUMN ... TYPE UUID revalidates existing CHECK
	// constraints after canonicalization (e.g., compact 32-char value becomes 36 chars).
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_alter_uuid_chk" ("id" INT PRIMARY KEY, "u" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_alter_uuid_chk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_alter_uuid_chk" ("id", "u") VALUES (1, '`+compactID+`')`); err != nil {
		t.Fatalf("INSERT t_alter_uuid_chk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_alter_uuid_chk" ADD CONSTRAINT chk_uuid_len CHECK (length("u") = 32)`); err != nil {
		t.Fatalf("ALTER TABLE ADD CONSTRAINT chk_uuid_len: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_alter_uuid_chk" ALTER COLUMN "u" TYPE UUID`); err == nil {
		t.Fatalf("expected CHECK violation when canonical UUID (36 chars) fails length(u) = 32")
	}

	// Regression 10: non-PK bound parameter comparison normalizes UUID spellings and rejects invalid with 22P02.
	for _, spelling := range []string{upperID, compactID, bracedID} {
		var gotID int64
		if err := db.QueryRowContext(ctx, `SELECT "id" FROM "t_uuid_cmp" WHERE "u" = $1`, spelling).Scan(&gotID); err != nil {
			t.Fatalf("SELECT non-PK param %q: %v", spelling, err)
		}
		if gotID != 1 {
			t.Fatalf("SELECT non-PK param %q got id=%d, want 1", spelling, gotID)
		}
	}
	var badParamID int64
	err = db.QueryRowContext(ctx, `SELECT "id" FROM "t_uuid_cmp" WHERE "u" = $1`, "bad").Scan(&badParamID)
	if err == nil {
		t.Fatalf("expected SQLSTATE 22P02 for invalid non-PK UUID param, got nil")
	}
	var stater interface{ SQLState() string }
	if !errors.As(err, &stater) || stater.SQLState() != "22P02" {
		t.Fatalf("expected SQLSTATE 22P02 for invalid non-PK UUID param, got %T: %v", err, err)
	}

	// Regression 11: literal BETWEEN with uppercase/compact/braced UUID spellings.
	for _, spelling := range []string{upperID, compactID, bracedID} {
		var cnt int64
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE '`+spelling+`' BETWEEN "u" AND "u"`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT literal BETWEEN %q: %v", spelling, err)
		}
		if cnt != 1 {
			t.Fatalf("SELECT literal BETWEEN %q count = %d, want 1", spelling, cnt)
		}
	}

	// Regression 12: ALTER TABLE ADD COLUMN _id UUID canonicalizes physical row keys
	// and rejects duplicate canonical collisions.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_add_canon_id" ("email" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_add_canon_id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_add_canon_id" ("_id", "email") VALUES ('`+upperID+`', 'canon@example.com')`); err != nil {
		t.Fatalf("INSERT t_add_canon_id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_add_canon_id" ADD COLUMN "_id" UUID`); err != nil {
		t.Fatalf("ALTER TABLE t_add_canon_id ADD COLUMN _id UUID: %v", err)
	}
	var canonID string
	if err := db.QueryRowContext(ctx, `SELECT "_id" FROM "t_add_canon_id" WHERE "_id" = '`+lowerID+`'`).Scan(&canonID); err != nil {
		t.Fatalf("SELECT canonical _id after ALTER TABLE ADD COLUMN _id UUID: %v", err)
	}
	if canonID != lowerID {
		t.Fatalf("canonical _id = %q, want %q", canonID, lowerID)
	}

	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_add_dup_id" ("email" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_add_dup_id: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_add_dup_id" ("_id", "email") VALUES ('`+upperID+`', 'a@example.com'), ('`+compactID+`', 'b@example.com')`); err != nil {
		t.Fatalf("INSERT t_add_dup_id: %v", err)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_add_dup_id" ADD COLUMN "_id" UUID`)
	if err == nil {
		t.Fatalf("expected duplicate canonical UUID error on ADD COLUMN _id UUID")
	}
	var dupErr *tdbsql.SQLStateError
	if !errors.As(err, &dupErr) || dupErr.Code != "23505" {
		t.Fatalf("expected SQLSTATE 23505 on duplicate canonical UUID, got %T: %v", err, err)
	}

	// Regression 13: CHECK (u <> '<UPPER>') normalizes the UUID literal in memTable evaluation.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_chk_uuid" ("id" INT PRIMARY KEY, "u" UUID NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE t_chk_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_chk_uuid" ("id", "u") VALUES (1, '`+lowerID+`')`); err != nil {
		t.Fatalf("INSERT t_chk_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_chk_uuid" ADD CONSTRAINT chk_not_id CHECK ("u" <> '`+upperID+`')`); err == nil {
		t.Fatalf("expected CHECK violation for u <> uppercase identical UUID")
	}

	// Regression 14: explicit ::uuid cast validates & normalizes in INSERT and DEFAULT.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_cast_uuid" ("id" INT PRIMARY KEY, "u" UUID DEFAULT '`+upperOwner+`'::uuid)`); err != nil {
		t.Fatalf("CREATE TABLE t_cast_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_cast_uuid" ("id") VALUES (1)`); err != nil {
		t.Fatalf("INSERT t_cast_uuid default cast: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_cast_uuid" ("id", "u") VALUES (2, $1::uuid)`, upperID); err != nil {
		t.Fatalf("INSERT t_cast_uuid param cast: %v", err)
	}
	var defCast, paramCast string
	if err := db.QueryRowContext(ctx, `SELECT "u" FROM "t_cast_uuid" WHERE "id" = 1`).Scan(&defCast); err != nil || defCast != lowerOwner {
		t.Fatalf("default ::uuid = %q err=%v, want %q", defCast, err, lowerOwner)
	}
	if err := db.QueryRowContext(ctx, `SELECT "u" FROM "t_cast_uuid" WHERE "id" = 2`).Scan(&paramCast); err != nil || paramCast != lowerID {
		t.Fatalf("param ::uuid = %q err=%v, want %q", paramCast, err, lowerID)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_cast_uuid" ("id", "u") VALUES (3, $1::uuid)`, "bad"); err == nil {
		t.Fatalf("expected 22P02 for invalid ::uuid cast")
	}

	// Regression 15: DELETE ... USING and UPDATE ... FROM normalize UUID predicates & RHS values.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_src_uuid" ("id" INT PRIMARY KEY, "val" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_src_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_src_uuid" ("id", "val") VALUES (1, '`+upperID+`'), (2, 'bad')`); err != nil {
		t.Fatalf("INSERT t_src_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM "t_chk_uuid" USING "t_src_uuid" WHERE "t_chk_uuid"."id" = "t_src_uuid"."id" AND "t_chk_uuid"."u" <> 'bad'`); err == nil {
		t.Fatalf("expected 22P02 for DELETE ... USING with invalid UUID literal")
	}
	if _, err := db.ExecContext(ctx, `UPDATE "t_chk_uuid" SET "u" = "t_src_uuid"."val" FROM "t_src_uuid" WHERE "t_chk_uuid"."id" = "t_src_uuid"."id" AND "t_src_uuid"."id" = 1`); err != nil {
		t.Fatalf("UPDATE ... FROM valid uppercase UUID: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE "t_chk_uuid" SET "u" = "t_src_uuid"."val" FROM "t_src_uuid" WHERE "t_src_uuid"."id" = 2`); err == nil {
		t.Fatalf("expected 22P02 for UPDATE ... FROM invalid UUID value")
	}

	// Regression 16: point _id UUID lookup/mutation normalizes literal and param values.
	if _, err := db.ExecContext(ctx, `UPDATE "t_add_canon_id" SET "email" = 'pt-lit@example.com' WHERE "_id" = '`+upperID+`'`); err != nil {
		t.Fatalf("UPDATE point _id uppercase literal: %v", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE "t_add_canon_id" SET "email" = 'pt-param@example.com' WHERE "_id" = $1`, compactID); err != nil {
		t.Fatalf("UPDATE point _id compact param: %v", err)
	}
	var ptEmail string
	if err := db.QueryRowContext(ctx, `SELECT "email" FROM "t_add_canon_id" WHERE "_id" = '`+lowerID+`'`).Scan(&ptEmail); err != nil || ptEmail != "pt-param@example.com" {
		t.Fatalf("point _id email = %q err=%v, want pt-param@example.com", ptEmail, err)
	}
	_, err = db.ExecContext(ctx, `UPDATE "t_add_canon_id" SET "email" = 'bad' WHERE "_id" = 'bad'`)
	assertInvalidUUID("UPDATE point _id invalid literal", err)
	_, err = db.ExecContext(ctx, `UPDATE "t_add_canon_id" SET "email" = 'bad' WHERE "_id" = $1`, "bad")
	assertInvalidUUID("UPDATE point _id invalid param", err)

	// Regression 17: ALTER COLUMN ... TYPE UUID rejects FK column changes that alter existing values (0A000).
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_fk_parent_u" ("id" TEXT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE t_fk_parent_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_fk_parent_u" ("id") VALUES ('`+upperID+`')`); err != nil {
		t.Fatalf("INSERT t_fk_parent_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_fk_child_u" ("id" INT PRIMARY KEY, "pid" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_fk_child_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_fk_child_u" ("id", "pid") VALUES (1, '`+upperID+`')`); err != nil {
		t.Fatalf("INSERT t_fk_child_u: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_fk_child_u" ADD CONSTRAINT fk_parent_u FOREIGN KEY ("pid") REFERENCES "t_fk_parent_u"("id")`); err != nil {
		t.Fatalf("ALTER TABLE ADD CONSTRAINT fk_parent_u: %v", err)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_fk_child_u" ALTER COLUMN "pid" TYPE UUID`)
	if err == nil {
		t.Fatalf("expected SQLSTATE 0A000 when altering FK child column to UUID changes values")
	}
	var fkErr *tdbsql.SQLStateError
	if !errors.As(err, &fkErr) || fkErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for FK child UUID alter, got %T: %v", err, err)
	}

	// Regression 18: reject UUID columns on ENGINE = column (0A000).
	_, err = db.ExecContext(ctx, `CREATE TABLE "t_col_uuid" ("id" UUID PRIMARY KEY) ENGINE = column`)
	if err == nil {
		t.Fatalf("expected SQLSTATE 0A000 for UUID column on ENGINE = column")
	}
	var engErr *tdbsql.SQLStateError
	if !errors.As(err, &engErr) || engErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for ENGINE = column UUID, got %T: %v", err, err)
	}

	// Regression 19: CastExpr targeting UUID normalizes RHS and rejects invalid with 22P02.
	var castEqID int64
	if err := db.QueryRowContext(ctx, `SELECT "id" FROM "t_uuid_cmp" WHERE "u"::uuid = '`+upperID+`'`).Scan(&castEqID); err != nil || castEqID != 1 {
		t.Fatalf("SELECT u::uuid = uppercase got id=%d err=%v, want 1", castEqID, err)
	}
	_, err = db.ExecContext(ctx, `DELETE FROM "t_uuid_cmp" WHERE "u"::uuid <> 'bad'`)
	assertInvalidUUID("DELETE with u::uuid <> invalid", err)

	// Regression 20: simple CASE <uuid> WHEN <UPPER> normalizes in SELECT and CHECK.
	var caseRes string
	if err := db.QueryRowContext(ctx, `SELECT CASE "u" WHEN '`+upperID+`' THEN 'hit' ELSE 'miss' END FROM "t_uuid_cmp" WHERE "id" = 1`).Scan(&caseRes); err != nil || caseRes != "hit" {
		t.Fatalf("simple CASE uppercase UUID got %q err=%v, want hit", caseRes, err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_chk_uuid" ADD CONSTRAINT chk_case_not_id CHECK (CASE "u" WHEN '`+upperID+`' THEN false ELSE true END)`); err == nil {
		t.Fatalf("expected CHECK violation for simple CASE matching uppercase UUID")
	}

	// Regression 21: reject UUID on ENGINE = vector and ALTER TABLE doc ADD COLUMN u UUID (0A000).
	_, err = db.ExecContext(ctx, `CREATE TABLE "t_vec_uuid" ("id" UUID PRIMARY KEY) ENGINE = vector`)
	if err == nil {
		t.Fatalf("expected SQLSTATE 0A000 for UUID column on ENGINE = vector")
	}
	var vecErr *tdbsql.SQLStateError
	if !errors.As(err, &vecErr) || vecErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for ENGINE = vector UUID, got %T: %v", err, err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_doc_no_uuid" ("name" TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE t_doc_no_uuid: %v", err)
	}
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_doc_no_uuid" ADD COLUMN "u" UUID`)
	if err == nil {
		t.Fatalf("expected SQLSTATE 0A000 for ALTER TABLE doc ADD COLUMN u UUID")
	}
	var docAddErr *tdbsql.SQLStateError
	if !errors.As(err, &docAddErr) || docAddErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for doc ADD COLUMN UUID, got %T: %v", err, err)
	}

	// Regression 22: non-null non-string literals compared with UUID fail with 42883.
	for _, stmt := range []string{
		`DELETE FROM "t_uuid_cmp" WHERE "u" <> 123`,
		`DELETE FROM "t_uuid_cmp" WHERE "u" NOT IN (123)`,
	} {
		_, err := db.ExecContext(ctx, stmt)
		if err == nil {
			t.Fatalf("expected SQLSTATE 42883 for %s", stmt)
		}
		var opErr *tdbsql.SQLStateError
		if !errors.As(err, &opErr) || opErr.Code != "42883" {
			t.Fatalf("expected SQLSTATE 42883 for %s, got %T: %v", stmt, err, err)
		}
	}

	// Regression 23: recursive UUID AST detection through COALESCE.
	var coalCnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE COALESCE("u", "u") <> '`+upperID+`'`).Scan(&coalCnt); err != nil {
		t.Fatalf("SELECT COALESCE(u, u) <> uppercase: %v", err)
	}
	if coalCnt != 0 {
		t.Fatalf("COALESCE(u, u) <> uppercase count = %d, want 0", coalCnt)
	}

	// Regression 24: generated stored column sees UUID metadata.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_gen_uuid" ("id" INT PRIMARY KEY, "u" UUID NOT NULL, "is_match" BOOL GENERATED ALWAYS AS ("u" = '`+upperID+`') STORED)`); err != nil {
		t.Fatalf("CREATE TABLE t_gen_uuid: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_gen_uuid" ("id", "u") VALUES (1, '`+lowerID+`')`); err != nil {
		t.Fatalf("INSERT t_gen_uuid: %v", err)
	}
	var isMatch bool
	if err := db.QueryRowContext(ctx, `SELECT "is_match" FROM "t_gen_uuid" WHERE "id" = 1`).Scan(&isMatch); err != nil || !isMatch {
		t.Fatalf("generated is_match = %v err=%v, want true", isMatch, err)
	}

	// Regression 25: COALESCE(u, '<lit>') normalizes both fallback literal and comparison operand.
	var coalLitCnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE COALESCE("u", '00000000-0000-0000-0000-000000000000') <> '`+upperID+`'`).Scan(&coalLitCnt); err != nil {
		t.Fatalf("SELECT COALESCE(u, zero) <> uppercase: %v", err)
	}
	if coalLitCnt != 0 {
		t.Fatalf("COALESCE(u, zero) <> uppercase count = %d, want 0", coalLitCnt)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM "t_uuid_cmp" WHERE COALESCE("u", '00000000-0000-0000-0000-000000000000') <> '`+upperID+`'`); err != nil {
		t.Fatalf("DELETE COALESCE(u, zero) <> uppercase: %v", err)
	}
	var afterCoalDel int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp"`).Scan(&afterCoalDel); err != nil || afterCoalDel != 1 {
		t.Fatalf("t_uuid_cmp count after non-matching COALESCE DELETE = %d err=%v, want 1", afterCoalDel, err)
	}

	// Regression 26: NULLIF(u, '<UPPER>') -> NULL and NULLIF(u, 'bad') -> 22P02.
	var nullifRes stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT NULLIF("u", '`+upperID+`') FROM "t_uuid_cmp" WHERE "id" = 1`).Scan(&nullifRes); err != nil {
		t.Fatalf("SELECT NULLIF(u, uppercase): %v", err)
	}
	if nullifRes.Valid {
		t.Fatalf("NULLIF(u, uppercase) = %q, want NULL", nullifRes.String)
	}
	err = db.QueryRowContext(ctx, `SELECT NULLIF("u", 'bad') FROM "t_uuid_cmp" WHERE "id" = 1`).Scan(&nullifRes)
	assertInvalidUUID("SELECT NULLIF(u, 'bad')", err)

	// Regression 27: COALESCE/CASE with fallback $1 param normalizes UUID and rejects invalid with 22P02.
	var coalParamCnt int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE COALESCE("u", $1) <> '`+upperID+`'`, upperID).Scan(&coalParamCnt); err != nil {
		t.Fatalf("SELECT COALESCE(u, $1) <> uppercase: %v", err)
	}
	if coalParamCnt != 0 {
		t.Fatalf("COALESCE(u, $1) <> uppercase count = %d, want 0", coalParamCnt)
	}
	err = db.QueryRowContext(ctx, `SELECT COUNT(*) FROM "t_uuid_cmp" WHERE COALESCE(NULLIF("u", '`+upperID+`'), $1) <> '`+upperID+`'`, "bad").Scan(&coalParamCnt)
	if err == nil {
		t.Fatalf("expected SQLSTATE 22P02 for COALESCE(NULLIF(u, upper), $1) with invalid param")
	}
	if !errors.As(err, &stater) || stater.SQLState() != "22P02" {
		t.Fatalf("expected SQLSTATE 22P02 for COALESCE fallback param, got %T: %v", err, err)
	}
	var caseParamVal string
	if err := db.QueryRowContext(ctx, `SELECT CASE WHEN "id" = 999 THEN "u" ELSE $1 END FROM "t_uuid_cmp" WHERE "id" = 1`, upperID).Scan(&caseParamVal); err != nil {
		t.Fatalf("SELECT CASE ELSE $1: %v", err)
	}
	if caseParamVal != lowerID {
		t.Fatalf("CASE ELSE $1 = %q, want %q", caseParamVal, lowerID)
	}

	// Regression 28: ALTER COLUMN ... TYPE UUID USING NULL on a FK column is rejected (0A000).
	_, err = db.ExecContext(ctx, `ALTER TABLE "t_fk_child_u" ALTER COLUMN "pid" TYPE UUID USING NULL`)
	if err == nil {
		t.Fatalf("expected SQLSTATE 0A000 for ALTER COLUMN FK TYPE UUID USING NULL")
	}
	if !errors.As(err, &fkErr) || fkErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for FK USING NULL, got %T: %v", err, err)
	}

	// Regression 29: converting UUID -> TEXT revalidates existing CHECK constraints.
	if _, err := db.ExecContext(ctx, `CREATE TABLE "t_uuid_to_text_chk" ("id" INT PRIMARY KEY, "u" UUID NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE t_uuid_to_text_chk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO "t_uuid_to_text_chk" ("id", "u") VALUES (1, '`+lowerID+`')`); err != nil {
		t.Fatalf("INSERT t_uuid_to_text_chk: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_uuid_to_text_chk" ADD CONSTRAINT chk_upper_eq CHECK ("u" = '`+upperID+`')`); err != nil {
		t.Fatalf("ALTER TABLE ADD CONSTRAINT chk_upper_eq: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE "t_uuid_to_text_chk" ALTER COLUMN "u" TYPE TEXT`); err == nil {
		t.Fatalf("expected CHECK violation when converting UUID column to TEXT (lowercase != uppercase)")
	}

	// Regression 30: ON CONFLICT eval table preserves UUID metadata for excluded/existing comparisons.
	ocDB, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open for ON CONFLICT UUID test: %v", err)
	}
	defer func() { _ = ocDB.Close() }()
	if _, err := ocDB.ExecContext(ctx, `CREATE TABLE "t_oc_uuid" ("id" INT PRIMARY KEY, "u" UUID NOT NULL, "note" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE t_oc_uuid: %v", err)
	}
	if _, err := ocDB.ExecContext(ctx, `INSERT INTO "t_oc_uuid" ("id", "u", "note") VALUES (1, '`+lowerID+`', 'orig')`); err != nil {
		t.Fatalf("INSERT t_oc_uuid: %v", err)
	}
	if _, err := ocDB.ExecContext(ctx, `INSERT INTO "t_oc_uuid" ("id", "u", "note") VALUES (1, '`+lowerID+`', 'new') ON CONFLICT ("id") DO UPDATE SET "note" = excluded."note" WHERE excluded."u" = '`+upperID+`'`); err != nil {
		t.Fatalf("ON CONFLICT WHERE excluded.u = uppercase: %v", err)
	}
	var ocNote string
	if err := ocDB.QueryRowContext(ctx, `SELECT "note" FROM "t_oc_uuid" WHERE "id" = 1`).Scan(&ocNote); err != nil || ocNote != "new" {
		t.Fatalf("ON CONFLICT note = %q err=%v, want new", ocNote, err)
	}

	// Regression 31: projected COALESCE(u, NULL) preserves UUID metadata in outer subquery.
	var projEq bool
	if err := db.QueryRowContext(ctx, `SELECT x = '`+upperID+`' FROM (SELECT COALESCE("u", NULL) AS x FROM "t_uuid_cmp" WHERE "id" = 1) s`).Scan(&projEq); err != nil || !projEq {
		t.Fatalf("projected COALESCE UUID eq uppercase = %v err=%v, want true", projEq, err)
	}

	// Regression 32: scalar subquery returning UUID preserves UUID normalization in outer comparison.
	var subqEq bool
	if err := db.QueryRowContext(ctx, `SELECT (SELECT "u" FROM "t_uuid_cmp" WHERE "id" = 1) = '`+upperID+`'`).Scan(&subqEq); err != nil || !subqEq {
		t.Fatalf("scalar subquery UUID eq uppercase = %v err=%v, want true", subqEq, err)
	}

	// Regression 33: IN / NOT IN subquery normalizes UUID probe and member values.
	var inSubq, notInSubq bool
	if err := db.QueryRowContext(ctx, `SELECT '`+upperID+`' IN (SELECT "u" FROM "t_uuid_cmp")`).Scan(&inSubq); err != nil || !inSubq {
		t.Fatalf("uppercase IN (SELECT u ...) = %v err=%v, want true", inSubq, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT '`+upperID+`' NOT IN (SELECT "u" FROM "t_uuid_cmp")`).Scan(&notInSubq); err != nil || notInSubq {
		t.Fatalf("uppercase NOT IN (SELECT u ...) = %v err=%v, want false", notInSubq, err)
	}

	// Regression 34: IN / NOT IN list with ::uuid element normalizes the probe literal.
	var inListUUID, notInListUUID bool
	if err := db.QueryRowContext(ctx, `SELECT '`+upperID+`' IN ('`+lowerID+`'::uuid)`).Scan(&inListUUID); err != nil || !inListUUID {
		t.Fatalf("uppercase IN (lower::uuid) = %v err=%v, want true", inListUUID, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT '`+upperID+`' NOT IN ('`+lowerID+`'::uuid)`).Scan(&notInListUUID); err != nil || notInListUUID {
		t.Fatalf("uppercase NOT IN (lower::uuid) = %v err=%v, want false", notInListUUID, err)
	}

	// Regression 35: MIN(u) and MAX(u) preserve UUID typing for outer comparisons.
	var minEq, maxEq bool
	if err := db.QueryRowContext(ctx, `SELECT MIN("u") = '`+upperID+`' FROM "t_uuid_cmp"`).Scan(&minEq); err != nil || !minEq {
		t.Fatalf("MIN(u) = uppercase got %v err=%v, want true", minEq, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT MAX("u") = '`+upperID+`' FROM "t_uuid_cmp"`).Scan(&maxEq); err != nil || !maxEq {
		t.Fatalf("MAX(u) = uppercase got %v err=%v, want true", maxEq, err)
	}

	// Regression 36: NULLIF(upper, u) infers UUID typing from its second operand.
	var nullIfRevVal stdsql.NullString
	if err := db.QueryRowContext(ctx, `SELECT NULLIF('`+upperID+`', "u") FROM "t_uuid_cmp" WHERE "id" = 1`).Scan(&nullIfRevVal); err != nil || nullIfRevVal.Valid {
		t.Fatalf("NULLIF(upper, u) = %+v err=%v, want NULL", nullIfRevVal, err)
	}
	var nullIfRevEq bool
	if err := db.QueryRowContext(ctx, `SELECT NULLIF('00000000-0000-0000-0000-000000000000', "u") = '00000000000000000000000000000000' FROM "t_uuid_cmp" WHERE "id" = 1`).Scan(&nullIfRevEq); err != nil || !nullIfRevEq {
		t.Fatalf("NULLIF(zero, u) = compact zero got %v err=%v, want true", nullIfRevEq, err)
	}

	// Regression 37: materialized MIN(u) aggregate output slot preserves UUID typing.
	var minSlotEq bool
	if err := db.QueryRowContext(ctx, `SELECT m = '`+upperID+`' FROM (SELECT MIN("u") AS m FROM "t_uuid_cmp") s`).Scan(&minSlotEq); err != nil || !minSlotEq {
		t.Fatalf("subquery MIN(u) slot = uppercase got %v err=%v, want true", minSlotEq, err)
	}

	// Regression 38: window function FIRST_VALUE(u) OVER () preserves UUID typing.
	var winUUIDEq bool
	if err := db.QueryRowContext(ctx, `SELECT FIRST_VALUE("u") OVER (ORDER BY "id") = '`+upperID+`' FROM "t_uuid_cmp" ORDER BY "id" LIMIT 1`).Scan(&winUUIDEq); err != nil || !winUUIDEq {
		t.Fatalf("FIRST_VALUE(u) OVER () = uppercase got %v err=%v, want true", winUUIDEq, err)
	}
}
