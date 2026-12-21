package sql_test

import (
	stdsql "database/sql"
	"testing"
)

func TestSQLPGCatalogTemporalAndArrayTypes(t *testing.T) {
	dir := t.TempDir()
	db, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ddl := `CREATE TABLE temporal_meta (
		id BIGINT NOT NULL PRIMARY KEY,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		ts TIMESTAMP,
		ts_p6 TIMESTAMP(6),
		tstz_p3 TIMESTAMPTZ(3),
		ts_wtz TIMESTAMP WITH TIME ZONE,
		ts_wotz TIMESTAMP WITHOUT TIME ZONE,
		d DATE,
		label TEXT
	) ENGINE = row`
	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("CREATE TABLE temporal_meta: %v", err)
	}

	if _, err := db.Exec(`ALTER TABLE temporal_meta ADD COLUMN extra_d DATE`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN extra_d DATE: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE temporal_meta ADD COLUMN extra_tstz TIMESTAMPTZ(3)`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN extra_tstz TIMESTAMPTZ(3): %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE temporal_meta ADD COLUMN extra_ts TIMESTAMP`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN extra_ts TIMESTAMP: %v", err)
	}

	type attrRow struct {
		name     string
		oid      int64
		attlen   int64
		typname  string
		typlen   int64
		typarray int64
	}
	rows, err := db.Query(`
		SELECT a.attname, a.atttypid, a.attlen, t.typname, t.typlen, t.typarray
		FROM pg_catalog.pg_attribute a
		JOIN pg_catalog.pg_class c ON a.attrelid = c.oid
		JOIN pg_catalog.pg_type t ON a.atttypid = t.oid
		WHERE c.relname = 'temporal_meta' AND a.attnum > 0 AND a.attisdropped = false
		ORDER BY a.attnum
	`)
	if err != nil {
		t.Fatalf("query pg_attribute: %v", err)
	}
	defer func() { _ = rows.Close() }()

	var gotAttrs []attrRow
	for rows.Next() {
		var r attrRow
		if err := rows.Scan(&r.name, &r.oid, &r.attlen, &r.typname, &r.typlen, &r.typarray); err != nil {
			t.Fatalf("scan pg_attribute: %v", err)
		}
		gotAttrs = append(gotAttrs, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}

	wantAttrs := []attrRow{
		{"id", 20, 8, "int8", 8, 1016},
		{"applied_at", 1184, 8, "timestamptz", 8, 1185},
		{"ts", 1114, 8, "timestamp", 8, 1115},
		{"ts_p6", 1114, 8, "timestamp", 8, 1115},
		{"tstz_p3", 1184, 8, "timestamptz", 8, 1185},
		{"ts_wtz", 1184, 8, "timestamptz", 8, 1185},
		{"ts_wotz", 1114, 8, "timestamp", 8, 1115},
		{"d", 1082, 4, "date", 4, 1182},
		{"label", 25, -1, "text", -1, 1009},
		{"extra_d", 1082, 4, "date", 4, 1182},
		{"extra_tstz", 1184, 8, "timestamptz", 8, 1185},
		{"extra_ts", 1114, 8, "timestamp", 8, 1115},
	}
	if len(gotAttrs) != len(wantAttrs) {
		t.Fatalf("pg_attribute len = %d, want %d: %+v", len(gotAttrs), len(wantAttrs), gotAttrs)
	}
	for i := range wantAttrs {
		if gotAttrs[i] != wantAttrs[i] {
			t.Fatalf("pg_attribute[%d] = %+v, want %+v", i, gotAttrs[i], wantAttrs[i])
		}
	}

	// Verify information_schema.columns data_type and udt_name.
	type infoRow struct {
		name     string
		dataType string
		udtName  string
	}
	irows, err := db.Query(`
		SELECT column_name, data_type, udt_name
		FROM information_schema.columns
		WHERE table_name = 'temporal_meta'
		ORDER BY ordinal_position
	`)
	if err != nil {
		t.Fatalf("query information_schema.columns: %v", err)
	}
	defer func() { _ = irows.Close() }()

	var gotInfo []infoRow
	for irows.Next() {
		var r infoRow
		if err := irows.Scan(&r.name, &r.dataType, &r.udtName); err != nil {
			t.Fatalf("scan information_schema.columns: %v", err)
		}
		gotInfo = append(gotInfo, r)
	}
	if err := irows.Err(); err != nil {
		t.Fatalf("irows.Err: %v", err)
	}

	wantInfo := []infoRow{
		{"id", "bigint", "int8"},
		{"applied_at", "timestamp with time zone", "timestamptz"},
		{"ts", "timestamp without time zone", "timestamp"},
		{"ts_p6", "timestamp without time zone", "timestamp"},
		{"tstz_p3", "timestamp with time zone", "timestamptz"},
		{"ts_wtz", "timestamp with time zone", "timestamptz"},
		{"ts_wotz", "timestamp without time zone", "timestamp"},
		{"d", "date", "date"},
		{"label", "text", "text"},
		{"extra_d", "date", "date"},
		{"extra_tstz", "timestamp with time zone", "timestamptz"},
		{"extra_ts", "timestamp without time zone", "timestamp"},
	}
	if len(gotInfo) != len(wantInfo) {
		t.Fatalf("information_schema.columns len = %d, want %d: %+v", len(gotInfo), len(wantInfo), gotInfo)
	}
	for i := range wantInfo {
		if gotInfo[i] != wantInfo[i] {
			t.Fatalf("information_schema.columns[%d] = %+v, want %+v", i, gotInfo[i], wantInfo[i])
		}
	}

	// Verify newly added array rows in pg_catalog.pg_type.
	type arrTypeRow struct {
		oid      int64
		name     string
		typlen   int64
		category string
		typelem  int64
	}
	wantArrays := []arrTypeRow{
		{1014, "_bpchar", -1, "A", 1042},
		{1115, "_timestamp", -1, "A", 1114},
		{1182, "_date", -1, "A", 1082},
		{1185, "_timestamptz", -1, "A", 1184},
		{2951, "_uuid", -1, "A", 2950},
	}
	for _, want := range wantArrays {
		var got arrTypeRow
		err := db.QueryRow(`SELECT oid, typname, typlen, typcategory, typelem FROM pg_catalog.pg_type WHERE oid = $1`, want.oid).
			Scan(&got.oid, &got.name, &got.typlen, &got.category, &got.typelem)
		if err != nil {
			t.Fatalf("pg_type oid=%d: %v", want.oid, err)
		}
		if got != want {
			t.Fatalf("pg_type oid=%d: got %+v, want %+v", want.oid, got, want)
		}
	}
}
