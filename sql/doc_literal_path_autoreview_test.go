package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestDocLiteralPath_TxScalarObjectAndDoubleEscapeCollision(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	_, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_tx_lit",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "grp", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
					{Name: `a\b`, Type: collections.RowColJSON, DeclaredType: "JSON", NotNull: true},
					{Name: `a\\b`, Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_tx_lit): %v", err)
	}
	col, err := mgr.OpenCollection("doc_tx_lit")
	if err != nil {
		t.Fatalf("OpenCollection(doc_tx_lit): %v", err)
	}
	// Row 1 has an object under literal "a\b" (triggers ProjectedScalarOther).
	if _, err := col.Insert([]byte("r1"), []byte(`{"id":1,"grp":"g1","a\\b":{"city":"Paris"},"a\\\\b":"double_bslash_1"}`)); err != nil {
		t.Fatalf("Insert r1: %v", err)
	}
	// Row 2 has a scalar under literal "a\b".
	if _, err := col.Insert([]byte("r2"), []byte(`{"id":2,"grp":"g2","a\\b":"scalar_val","a\\\\b":"double_bslash_2"}`)); err != nil {
		t.Fatalf("Insert r2: %v", err)
	}

	assertJSONCity := func(t *testing.T, label, raw, wantCity string) {
		t.Helper()
		var obj map[string]any
		if err := json.Unmarshal([]byte(raw), &obj); err != nil {
			t.Fatalf("%s: json.Unmarshal(%q): %v", label, raw, err)
		}
		if got, _ := obj["city"].(string); got != wantCity {
			t.Fatalf("%s: city = %q (raw=%q), want %q", label, got, raw, wantCity)
		}
	}

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Plain SELECT on committed object row + double-encoding collision columns.
	var objRaw, dblBS string
	if err := tx.QueryRow(`SELECT "a\b", "a\\b" FROM doc_tx_lit WHERE id = 1 AND "a\\b" = 'double_bslash_1'`).Scan(&objRaw, &dblBS); err != nil {
		t.Fatalf("tx plain SELECT object row: %v", err)
	}
	assertJSONCity(t, "tx plain SELECT a\\b object", objRaw, "Paris")
	if dblBS != "double_bslash_1" {
		t.Fatalf("tx plain SELECT collision col a\\\\b = %q, want double_bslash_1", dblBS)
	}

	// 2. Plain SELECT on committed scalar row.
	var scalarRaw string
	if err := tx.QueryRow(`SELECT "a\b", "a\\b" FROM doc_tx_lit WHERE id = 2`).Scan(&scalarRaw, &dblBS); err != nil {
		t.Fatalf("tx plain SELECT scalar row: %v", err)
	}
	if scalarRaw != `"scalar_val"` && scalarRaw != "scalar_val" {
		t.Fatalf("tx plain SELECT scalar a\\b = %q, want scalar_val", scalarRaw)
	}
	if dblBS != "double_bslash_2" {
		t.Fatalf("tx plain SELECT scalar collision col a\\\\b = %q, want double_bslash_2", dblBS)
	}

	// 3. Grouped SELECT on committed object row.
	var grp string
	if err := tx.QueryRow(`SELECT grp, MIN("a\b"), MIN("a\\b") FROM doc_tx_lit WHERE id = 1 GROUP BY grp`).Scan(&grp, &objRaw, &dblBS); err != nil {
		t.Fatalf("tx grouped SELECT object row: %v", err)
	}
	if grp != "g1" {
		t.Fatalf("tx grouped grp = %q, want g1", grp)
	}
	assertJSONCity(t, "tx grouped MIN(a\\b)", objRaw, "Paris")
	if dblBS != "double_bslash_1" {
		t.Fatalf("tx grouped collision col a\\\\b = %q, want double_bslash_1", dblBS)
	}

	// 4. Extended SELECT (window + subquery via loadCollectionToMemTableInTx) on committed rows.
	var rn int64
	if err := tx.QueryRow(`SELECT "a\b", "a\\b", row_number() OVER (ORDER BY id) FROM doc_tx_lit WHERE id = 1`).Scan(&objRaw, &dblBS, &rn); err != nil {
		t.Fatalf("tx extended window SELECT object row: %v", err)
	}
	assertJSONCity(t, "tx extended window a\\b", objRaw, "Paris")
	if dblBS != "double_bslash_1" || rn != 1 {
		t.Fatalf("tx extended window cols = (a\\\\b=%q, rn=%d), want (double_bslash_1, 1)", dblBS, rn)
	}

	var subCity string
	if err := tx.QueryRow(`SELECT "a\b"->>'city' FROM (SELECT * FROM doc_tx_lit WHERE id = 1) sub`).Scan(&subCity); err != nil {
		t.Fatalf("tx extended subquery SELECT a\\b->>city: %v", err)
	}
	if subCity != "Paris" {
		t.Fatalf("tx extended subquery city = %q, want Paris", subCity)
	}

	// 5. BSON committed object read under literal "a\b" and "a.b" in tx.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_tx_lit_bson",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatBSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: `a\b`, Type: collections.RowColJSON, DeclaredType: "JSON", NotNull: true},
					{Name: `a\\b`, Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_tx_lit_bson): %v", err)
	}
	bsonCol, err := mgr.OpenCollection("doc_tx_lit_bson")
	if err != nil {
		t.Fatalf("OpenCollection(doc_tx_lit_bson): %v", err)
	}
	rawBSON, err := bson.Marshal(bson.D{
		{Key: "id", Value: int64(1)},
		{Key: `a\b`, Value: bson.D{{Key: "city", Value: "Berlin"}}},
		{Key: `a\\b`, Value: "bson_dbl"},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := bsonCol.Insert([]byte("b1"), rawBSON); err != nil {
		t.Fatalf("bsonCol.Insert: %v", err)
	}
	txB, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txB): %v", err)
	}
	defer func() { _ = txB.Rollback() }()
	var bsonObj, bsonDbl string
	if err := txB.QueryRow(`SELECT "a\b", "a\\b" FROM doc_tx_lit_bson WHERE id = 1`).Scan(&bsonObj, &bsonDbl); err != nil {
		t.Fatalf("txB SELECT BSON object row: %v", err)
	}
	assertJSONCity(t, "txB BSON a\\b", bsonObj, "Berlin")
	if bsonDbl != "bson_dbl" {
		t.Fatalf("txB BSON a\\\\b = %q, want bson_dbl", bsonDbl)
	}

	// 6. Standalone literal "a\b" (no "a\\b" collision column) holding a committed
	//    object across plain, grouped, and extended SELECT inside a transaction.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_tx_obj_only",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "grp", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
					{Name: `a\b`, Type: collections.RowColJSON, DeclaredType: "JSON", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_tx_obj_only): %v", err)
	}
	objOnlyCol, err := mgr.OpenCollection("doc_tx_obj_only")
	if err != nil {
		t.Fatalf("OpenCollection(doc_tx_obj_only): %v", err)
	}
	if _, err := objOnlyCol.Insert([]byte("o1"), []byte(`{"id":1,"grp":"g1","a\\b":{"city":"Tokyo"}}`)); err != nil {
		t.Fatalf("objOnlyCol.Insert: %v", err)
	}
	txO, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txO): %v", err)
	}
	defer func() { _ = txO.Rollback() }()
	var gotPlainObj, gotGroupedObj, gotExtObj string
	if err := txO.QueryRow(`SELECT "a\b" FROM doc_tx_obj_only WHERE id = 1`).Scan(&gotPlainObj); err != nil {
		t.Fatalf("txO plain SELECT a\\b: %v", err)
	}
	assertJSONCity(t, "txO plain a\\b", gotPlainObj, "Tokyo")
	if err := txO.QueryRow(`SELECT MIN("a\b") FROM doc_tx_obj_only GROUP BY grp`).Scan(&gotGroupedObj); err != nil {
		t.Fatalf("txO grouped SELECT MIN(a\\b): %v", err)
	}
	assertJSONCity(t, "txO grouped MIN(a\\b)", gotGroupedObj, "Tokyo")
	var gotRN int64
	if err := txO.QueryRow(`SELECT "a\b", row_number() OVER (ORDER BY id) FROM doc_tx_obj_only`).Scan(&gotExtObj, &gotRN); err != nil {
		t.Fatalf("txO extended window SELECT a\\b: %v", err)
	}
	assertJSONCity(t, "txO extended window a\\b", gotExtObj, "Tokyo")
	if gotRN != 1 {
		t.Fatalf("txO extended rn = %d, want 1", gotRN)
	}
}

func TestDocLiteralPath_DeclaredDocColumnJSONOperators(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// (a) DocumentConstraints with declared `doc` column (DeclaredColumns == nil).
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_col_dc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "doc", Type: collections.RowColJSON, DeclaredType: "JSON", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_col_dc): %v", err)
	}
	dcCol, err := mgr.OpenCollection("doc_col_dc")
	if err != nil {
		t.Fatalf("OpenCollection(doc_col_dc): %v", err)
	}
	if _, err := dcCol.Insert([]byte("d1"), []byte(`{"id":1,"city":"top_city","doc":{"city":"doc_city"}}`)); err != nil {
		t.Fatalf("dcCol.Insert: %v", err)
	}

	// (b) Pre-D3 DeclaredColumns-only table with `doc` column and DocumentConstraints == nil.
	declaredCols := []string{"id", "doc"}
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_col_decl",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &declaredCols,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_col_decl): %v", err)
	}
	declCol, err := mgr.OpenCollection("doc_col_decl")
	if err != nil {
		t.Fatalf("OpenCollection(doc_col_decl): %v", err)
	}
	if _, err := declCol.Insert([]byte("d1"), []byte(`{"id":1,"city":"top_city","doc":{"city":"doc_city"}}`)); err != nil {
		t.Fatalf("declCol.Insert: %v", err)
	}

	// (b2) DeclaredColumns-only table where row omits `doc` key completely (only top-level city).
	declaredColsEmpty := []string{"id", "doc"}
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_col_decl_absent",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &declaredColsEmpty,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_col_decl_absent): %v", err)
	}
	declAbsentCol, err := mgr.OpenCollection("doc_col_decl_absent")
	if err != nil {
		t.Fatalf("OpenCollection(doc_col_decl_absent): %v", err)
	}
	if _, err := declAbsentCol.Insert([]byte("d1"), []byte(`{"id":1,"city":"top_city"}`)); err != nil {
		t.Fatalf("declAbsentCol.Insert: %v", err)
	}

	// (c) RowSchema table with declared `doc` JSON column.
	if _, err := db.Exec(`CREATE TABLE doc_col_row (id BIGINT PRIMARY KEY, city TEXT, doc JSON) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE doc_col_row: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_col_row (id, city, doc) VALUES (1, 'top_city', '{"city":"doc_city"}')`); err != nil {
		t.Fatalf("INSERT doc_col_row: %v", err)
	}

	// (d) Schemaless collection without a declared `doc` column (legacy whole-doc alias).
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_schemaless",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_schemaless): %v", err)
	}
	slCol, err := mgr.OpenCollection("doc_schemaless")
	if err != nil {
		t.Fatalf("OpenCollection(doc_schemaless): %v", err)
	}
	if _, err := slCol.Insert([]byte("s1"), []byte(`{"id":1,"city":"top_city"}`)); err != nil {
		t.Fatalf("slCol.Insert: %v", err)
	}

	type queryRunner interface {
		QueryRow(query string, args ...any) *stdsql.Row
	}
	checkDeclaredDocTable := func(t *testing.T, tbl string, runner queryRunner, mode string) {
		t.Helper()
		var arrowDoc, jeStaticDoc, jeDynDoc, arrowWhole, jeStaticWhole, jeDynWhole string
		if err := runner.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), _doc->>'city', JSON_EXTRACT(_doc, '$.city'), JSON_EXTRACT(_doc, $1) FROM `+tbl, "$.city").Scan(
			&arrowDoc, &jeStaticDoc, &jeDynDoc, &arrowWhole, &jeStaticWhole, &jeDynWhole,
		); err != nil {
			t.Fatalf("%s %s direct SELECT: %v", tbl, mode, err)
		}
		if arrowDoc != "doc_city" || jeStaticDoc != "doc_city" || jeDynDoc != "doc_city" {
			t.Fatalf("%s %s doc col = (arrow=%q, static=%q, dyn=%q), want all doc_city", tbl, mode, arrowDoc, jeStaticDoc, jeDynDoc)
		}
		if arrowWhole != "top_city" || jeStaticWhole != "top_city" || jeDynWhole != "top_city" {
			t.Fatalf("%s %s _doc = (arrow=%q, static=%q, dyn=%q), want all top_city", tbl, mode, arrowWhole, jeStaticWhole, jeDynWhole)
		}

		// Extended SQL / mem-table (lowerExprForMem) via window function.
		var rn int64
		if err := runner.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), _doc->>'city', JSON_EXTRACT(_doc, '$.city'), JSON_EXTRACT(_doc, $1), row_number() OVER () FROM `+tbl, "$.city").Scan(
			&arrowDoc, &jeStaticDoc, &jeDynDoc, &arrowWhole, &jeStaticWhole, &jeDynWhole, &rn,
		); err != nil {
			t.Fatalf("%s %s window SELECT: %v", tbl, mode, err)
		}
		if arrowDoc != "doc_city" || jeStaticDoc != "doc_city" || jeDynDoc != "doc_city" {
			t.Fatalf("%s %s window doc col = (arrow=%q, static=%q, dyn=%q), want all doc_city", tbl, mode, arrowDoc, jeStaticDoc, jeDynDoc)
		}
		if arrowWhole != "top_city" || jeStaticWhole != "top_city" || jeDynWhole != "top_city" || rn != 1 {
			t.Fatalf("%s %s window _doc = (arrow=%q, static=%q, dyn=%q, rn=%d), want all top_city", tbl, mode, arrowWhole, jeStaticWhole, jeDynWhole, rn)
		}
	}

	for _, tbl := range []string{"doc_col_dc", "doc_col_decl", "doc_col_row"} {
		checkDeclaredDocTable(t, tbl, db, "autocommit")
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin(%s): %v", tbl, err)
		}
		checkDeclaredDocTable(t, tbl, tx, "tx")
		_ = tx.Rollback()
	}

	// DeclaredColumns-only table with absent `doc` field must NOT fall back to top-level `_doc`.
	checkAbsentDeclaredDoc := func(t *testing.T, runner queryRunner, mode string) {
		t.Helper()
		var arrowDoc, jeStaticDoc, jeDynDoc stdsql.NullString
		var arrowWhole, jeStaticWhole string
		if err := runner.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), _doc->>'city', JSON_EXTRACT(_doc, '$.city') FROM doc_col_decl_absent`, "$.city").Scan(
			&arrowDoc, &jeStaticDoc, &jeDynDoc, &arrowWhole, &jeStaticWhole,
		); err != nil {
			t.Fatalf("doc_col_decl_absent %s direct: %v", mode, err)
		}
		if arrowDoc.Valid || jeStaticDoc.Valid || jeDynDoc.Valid {
			t.Fatalf("doc_col_decl_absent %s direct expected NULLs for absent declared doc col, got (%v, %v, %v)", mode, arrowDoc, jeStaticDoc, jeDynDoc)
		}
		if arrowWhole != "top_city" || jeStaticWhole != "top_city" {
			t.Fatalf("doc_col_decl_absent %s direct _doc = (%q, %q), want top_city", mode, arrowWhole, jeStaticWhole)
		}

		var rn int64
		if err := runner.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), _doc->>'city', JSON_EXTRACT(_doc, '$.city'), row_number() OVER () FROM doc_col_decl_absent`, "$.city").Scan(
			&arrowDoc, &jeStaticDoc, &jeDynDoc, &arrowWhole, &jeStaticWhole, &rn,
		); err != nil {
			t.Fatalf("doc_col_decl_absent %s window: %v", mode, err)
		}
		if arrowDoc.Valid || jeStaticDoc.Valid || jeDynDoc.Valid {
			t.Fatalf("doc_col_decl_absent %s window expected NULLs for absent declared doc col, got (%v, %v, %v)", mode, arrowDoc, jeStaticDoc, jeDynDoc)
		}
		if arrowWhole != "top_city" || jeStaticWhole != "top_city" || rn != 1 {
			t.Fatalf("doc_col_decl_absent %s window _doc = (%q, %q, rn=%d), want top_city", mode, arrowWhole, jeStaticWhole, rn)
		}
	}
	checkAbsentDeclaredDoc(t, db, "autocommit")
	txAbs, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txAbs): %v", err)
	}
	checkAbsentDeclaredDoc(t, txAbs, "tx")
	_ = txAbs.Rollback()

	// Legacy schemaless table without declared `doc` column keeps bare `doc` alias working.
	var slArrow, slStatic, slDyn string
	var slRN int64
	if err := db.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1) FROM doc_schemaless`, "$.city").Scan(&slArrow, &slStatic, &slDyn); err != nil {
		t.Fatalf("doc_schemaless direct: %v", err)
	}
	if slArrow != "top_city" || slStatic != "top_city" || slDyn != "top_city" {
		t.Fatalf("doc_schemaless direct = (%q, %q, %q), want top_city", slArrow, slStatic, slDyn)
	}
	if err := db.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), row_number() OVER () FROM doc_schemaless`, "$.city").Scan(&slArrow, &slStatic, &slDyn, &slRN); err != nil {
		t.Fatalf("doc_schemaless window: %v", err)
	}
	if slArrow != "top_city" || slStatic != "top_city" || slDyn != "top_city" || slRN != 1 {
		t.Fatalf("doc_schemaless window = (%q, %q, %q, rn=%d), want top_city", slArrow, slStatic, slDyn, slRN)
	}
}

func TestDocLiteralPath_JSONOperatorsOnEscapedColumnName(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	_, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_json_bslash",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: `a\b`, Type: collections.RowColJSON, DeclaredType: "JSON", NotNull: true},
					{Name: `str\json`, Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_json_bslash): %v", err)
	}
	col, err := mgr.OpenCollection("doc_json_bslash")
	if err != nil {
		t.Fatalf("OpenCollection(doc_json_bslash): %v", err)
	}
	if _, err := col.Insert([]byte("j1"), []byte(`{"id":1,"a\\b":{"city":"Paris","nested":{"zip":"75001"}},"str\\json":"{\"city\":\"Lyon\"}"}`)); err != nil {
		t.Fatalf("Insert j1: %v", err)
	}

	// Autocommit: arrow (->, ->>), static JSON_EXTRACT, qualified alias, and fallback JSON_EXTRACT on JSON string.
	var city, zip, jeCity, jeZip, strArrow, strStatic, strDyn string
	if err := db.QueryRow(
		`SELECT "a\b"->>'city', "a\b"->'nested'->>'zip', JSON_EXTRACT("a\b", '$.city'), JSON_EXTRACT("a\b", '$.nested.zip'), "str\json"->>'city', JSON_EXTRACT("str\json", '$.city'), JSON_EXTRACT("str\json", $1) FROM doc_json_bslash`,
		"$.city",
	).Scan(&city, &zip, &jeCity, &jeZip, &strArrow, &strStatic, &strDyn); err != nil {
		t.Fatalf("autocommit JSON ops on escaped column: %v", err)
	}
	if city != "Paris" || zip != "75001" || jeCity != "Paris" || jeZip != "75001" || strArrow != "Lyon" || strStatic != "Lyon" || strDyn != "Lyon" {
		t.Fatalf("autocommit JSON ops got (%q, %q, %q, %q, %q, %q, %q)", city, zip, jeCity, jeZip, strArrow, strStatic, strDyn)
	}

	// Qualified table alias in autocommit.
	if err := db.QueryRow(`SELECT t."a\b"->>'city', JSON_EXTRACT(t."a\b", '$.city') FROM doc_json_bslash AS t`).Scan(&city, &jeCity); err != nil {
		t.Fatalf("autocommit qualified alias JSON ops: %v", err)
	}
	if city != "Paris" || jeCity != "Paris" {
		t.Fatalf("autocommit qualified alias = (%q, %q), want (Paris, Paris)", city, jeCity)
	}

	// Transactional: arrow, static JSON_EXTRACT, AND dynamic JSON_EXTRACT on JSON object column `a\b`.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var dynCity string
	if err := tx.QueryRow(
		`SELECT "a\b"->>'city', "a\b"->'nested'->>'zip', JSON_EXTRACT("a\b", '$.city'), JSON_EXTRACT("a\b", $1) FROM doc_json_bslash`,
		"$.city",
	).Scan(&city, &zip, &jeCity, &dynCity); err != nil {
		t.Fatalf("tx JSON ops on escaped column: %v", err)
	}
	if city != "Paris" || zip != "75001" || jeCity != "Paris" || dynCity != "Paris" {
		t.Fatalf("tx JSON ops got (%q, %q, %q, %q)", city, zip, jeCity, dynCity)
	}

	// Extended SQL / mem-table (lowerExprForMem) in tx.
	var rn int64
	if err := tx.QueryRow(
		`SELECT "a\b"->>'city', JSON_EXTRACT("a\b", '$.city'), JSON_EXTRACT("a\b", $1), row_number() OVER () FROM doc_json_bslash`,
		"$.city",
	).Scan(&city, &jeCity, &dynCity, &rn); err != nil {
		t.Fatalf("tx window JSON ops on escaped column: %v", err)
	}
	if city != "Paris" || jeCity != "Paris" || dynCity != "Paris" || rn != 1 {
		t.Fatalf("tx window JSON ops got (%q, %q, %q, rn=%d)", city, jeCity, dynCity, rn)
	}
}

func TestDocLiteralPath_DeleteReturningConstrainedColumn(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	_, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_del_ret",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: `a\b`, Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_del_ret): %v", err)
	}
	col, err := mgr.OpenCollection("doc_del_ret")
	if err != nil {
		t.Fatalf("OpenCollection(doc_del_ret): %v", err)
	}
	if _, err := col.Insert([]byte("d1"), []byte(`{"id":1,"a\\b":"val1"}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if _, err := col.Insert([]byte("d2"), []byte(`{"id":2,"a\\b":"val2"}`)); err != nil {
		t.Fatalf("Insert d2: %v", err)
	}
	if _, err := col.Insert([]byte("d3"), []byte(`{"id":3,"a\\b":"val3"}`)); err != nil {
		t.Fatalf("Insert d3: %v", err)
	}

	// 1. Autocommit DELETE ... RETURNING _id (previously failed before delete ran).
	var gotID string
	if err := db.QueryRow(`DELETE FROM doc_del_ret WHERE id = 1 RETURNING _id`).Scan(&gotID); err != nil {
		t.Fatalf("autocommit DELETE RETURNING _id: %v", err)
	}
	if gotID != "d1" {
		t.Fatalf("autocommit DELETE RETURNING _id = %q, want d1", gotID)
	}

	// 2. Autocommit DELETE ... RETURNING _id, "a\b".
	var gotBS string
	if err := db.QueryRow(`DELETE FROM doc_del_ret WHERE id = 2 RETURNING _id, "a\b"`).Scan(&gotID, &gotBS); err != nil {
		t.Fatalf("autocommit DELETE RETURNING _id, a\\b: %v", err)
	}
	if gotID != "d2" || gotBS != "val2" {
		t.Fatalf("autocommit DELETE RETURNING cols = (%q, %q), want (d2, val2)", gotID, gotBS)
	}

	// 3. Tx DELETE ... RETURNING _id, "a\b".
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.QueryRow(`DELETE FROM doc_del_ret WHERE id = 3 RETURNING _id, "a\b"`).Scan(&gotID, &gotBS); err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx DELETE RETURNING _id, a\\b: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if gotID != "d3" || gotBS != "val3" {
		t.Fatalf("tx DELETE RETURNING cols = (%q, %q), want (d3, val3)", gotID, gotBS)
	}

	var rem int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM doc_del_ret`).Scan(&rem); err != nil {
		t.Fatalf("COUNT remaining: %v", err)
	}
	if rem != 0 {
		t.Fatalf("remaining rows = %d, want 0", rem)
	}
}

func TestDocLiteralColumn_RightJoinDocAliasNotShadowedByOtherSourceDocColumn(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE left_has_doc_col (id INT PRIMARY KEY, doc JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE left_has_doc_col: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO left_has_doc_col (id, doc) VALUES (1, '{"city":"left_doc_city"}')`); err != nil {
		t.Fatalf("INSERT left_has_doc_col: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE right_alias_target (id INT PRIMARY KEY, city TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE right_alias_target: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO right_alias_target (id, city) VALUES (1, 'right_alias_city')`); err != nil {
		t.Fatalf("INSERT right_alias_target: %v", err)
	}

	var arrowText, jsonExtract, arrowVal string
	if err := db.QueryRow(`
		SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), doc->'city'
		FROM left_has_doc_col
		RIGHT JOIN right_alias_target AS doc ON left_has_doc_col.id = doc.id
	`).Scan(&arrowText, &jsonExtract, &arrowVal); err != nil {
		t.Fatalf("RIGHT JOIN AS doc SELECT: %v", err)
	}
	if arrowText != "right_alias_city" || jsonExtract != "right_alias_city" || arrowVal != "right_alias_city" {
		t.Fatalf("RIGHT JOIN AS doc = (arrowText=%q, jsonExtract=%q, arrowVal=%q), want all right_alias_city", arrowText, jsonExtract, arrowVal)
	}

	// Single-table primary source named or aliased `doc` on a table that ALSO
	// declares a `doc` JSONB column must let the declared `doc` column win over
	// the primary source on both direct compiler and extended mem-table paths,
	// while `_doc` remains the explicit whole-document reference.
	var directCity, winCity, directWholeID, winWholeID string
	var rn int64
	if err := db.QueryRow(`SELECT doc->>'city', _doc->>'id' FROM left_has_doc_col AS doc`).Scan(&directCity, &directWholeID); err != nil {
		t.Fatalf("direct SELECT FROM left_has_doc_col AS doc: %v", err)
	}
	if err := db.QueryRow(`SELECT doc->>'city', _doc->>'id', row_number() OVER () FROM left_has_doc_col AS doc`).Scan(&winCity, &winWholeID, &rn); err != nil {
		t.Fatalf("window SELECT FROM left_has_doc_col AS doc: %v", err)
	}
	if directCity != "left_doc_city" || winCity != "left_doc_city" || directWholeID != "1" || winWholeID != "1" || rn != 1 {
		t.Fatalf("AS doc parity = (directCity=%q, winCity=%q, directWholeID=%q, winWholeID=%q, rn=%d), want (left_doc_city, left_doc_city, 1, 1, 1)", directCity, winCity, directWholeID, winWholeID, rn)
	}
}

func TestDocLiteralColumn_DeleteUsingPreservesDeclaredDocMetadataWhenAbsent(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	declaredCols := []string{"id", "city", "doc"}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "del_using_decl_absent",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &declaredCols,
		},
	}); err != nil {
		t.Fatalf("CreateCollection(del_using_decl_absent): %v", err)
	}
	col, err := mgr.OpenCollection("del_using_decl_absent")
	if err != nil {
		t.Fatalf("OpenCollection(del_using_decl_absent): %v", err)
	}
	if _, err := col.Insert([]byte("r1"), []byte(`{"id":1,"city":"top_city"}`)); err != nil {
		t.Fatalf("Insert r1: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE del_using_filter (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE TABLE del_using_filter: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO del_using_filter (id) VALUES (1)`); err != nil {
		t.Fatalf("INSERT del_using_filter: %v", err)
	}

	res, err := db.Exec(`
		DELETE FROM del_using_decl_absent
		USING del_using_filter
		WHERE del_using_decl_absent.id = del_using_filter.id
		  AND doc->>'city' = 'top_city'
	`)
	if err != nil {
		t.Fatalf("DELETE USING: %v", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		t.Fatalf("RowsAffected: %v", err)
	}
	if affected != 0 {
		t.Fatalf("DELETE USING deleted %d row(s), want 0 (absent declared doc column must produce NULL)", affected)
	}
	var rem int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM del_using_decl_absent`).Scan(&rem); err != nil {
		t.Fatalf("COUNT remaining: %v", err)
	}
	if rem != 1 {
		t.Fatalf("remaining rows = %d, want 1", rem)
	}
}

func TestDocLiteralPath_JSONArrowFallbacksPreserveBracketAndDollarKeys(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE arrow_special_keys (id INT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO arrow_special_keys (id, payload) VALUES (1, '{"a[b]":"bracket_val","a":{"b":"wrong_nested"},"$k":"dollar_val","k":"wrong_nodollar","[0]":"lit_zero"}')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Direct compiler fallback (both field target and computed expression target).
	var gotBracket, gotDollar, gotZero, compBracket, compDollar string
	if err := db.QueryRow(`
		SELECT payload->>'a[b]', payload->>'$k', payload->>'[0]',
		       COALESCE(payload, '{}')->>'a[b]', COALESCE(payload, '{}')->>'$k'
		FROM arrow_special_keys
	`).Scan(&gotBracket, &gotDollar, &gotZero, &compBracket, &compDollar); err != nil {
		t.Fatalf("direct arrow special keys: %v", err)
	}
	if gotBracket != "bracket_val" || gotDollar != "dollar_val" || gotZero != "lit_zero" || compBracket != "bracket_val" || compDollar != "dollar_val" {
		t.Fatalf("direct arrow special keys got (%q, %q, %q, %q, %q)", gotBracket, gotDollar, gotZero, compBracket, compDollar)
	}

	// In-memory / window lowerExprForMem path.
	var rn int64
	if err := db.QueryRow(`
		SELECT payload->>'a[b]', payload->>'$k', payload->>'[0]',
		       COALESCE(payload, '{}')->>'a[b]', COALESCE(payload, '{}')->>'$k',
		       row_number() OVER ()
		FROM arrow_special_keys
	`).Scan(&gotBracket, &gotDollar, &gotZero, &compBracket, &compDollar, &rn); err != nil {
		t.Fatalf("window arrow special keys: %v", err)
	}
	if gotBracket != "bracket_val" || gotDollar != "dollar_val" || gotZero != "lit_zero" || compBracket != "bracket_val" || compDollar != "dollar_val" || rn != 1 {
		t.Fatalf("window arrow special keys got (%q, %q, %q, %q, %q, rn=%d)", gotBracket, gotDollar, gotZero, compBracket, compDollar, rn)
	}
}

func TestDocLiteralPath_JSONExtractDoesNotSubstituteReservedMetadata(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_meta_keys",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("doc_meta_keys")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// Row 1 has NO literal _doc property; row 2 HAS a literal _doc property.
	if _, err := col.Insert([]byte("m1"), []byte(`{"id":1,"p":"$._doc","val":"plain"}`)); err != nil {
		t.Fatalf("Insert m1: %v", err)
	}
	if _, err := col.Insert([]byte("m2"), []byte(`{"id":2,"p":"$._doc","_doc":"literal_doc_prop"}`)); err != nil {
		t.Fatalf("Insert m2: %v", err)
	}

	checkMode := func(label, queryStr string) {
		t.Helper()
		rows, err := db.Query(queryStr)
		if err != nil {
			t.Fatalf("%s query: %v", label, err)
		}
		defer func() { _ = rows.Close() }()
		seen := map[int]bool{}
		rowCount := 0
		for rows.Next() {
			var id int
			var litDoc, dynDoc, arrowDoc stdsql.NullString
			if err := rows.Scan(&id, &litDoc, &dynDoc, &arrowDoc); err != nil {
				t.Fatalf("%s scan: %v", label, err)
			}
			seen[id] = true
			rowCount++
			if id == 1 {
				if litDoc.Valid || dynDoc.Valid || arrowDoc.Valid {
					t.Fatalf("%s row 1 (no literal _doc): got lit=%v dyn=%v arrow=%v, want all NULL", label, litDoc, dynDoc, arrowDoc)
				}
			} else if id == 2 {
				if !litDoc.Valid || litDoc.String != "literal_doc_prop" ||
					!dynDoc.Valid || dynDoc.String != "literal_doc_prop" ||
					!arrowDoc.Valid || arrowDoc.String != "literal_doc_prop" {
					t.Fatalf("%s row 2 (literal _doc): got lit=%v dyn=%v arrow=%v, want all literal_doc_prop", label, litDoc, dynDoc, arrowDoc)
				}
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", label, err)
		}
		if rowCount != 2 || !seen[1] || !seen[2] {
			t.Fatalf("%s: got rowCount=%d seen=%v, want 2 rows with IDs 1 and 2", label, rowCount, seen)
		}
	}

	checkMode("direct", `SELECT id, JSON_EXTRACT(_doc, '$._doc'), JSON_EXTRACT(_doc, p), _doc->>'_doc' FROM doc_meta_keys ORDER BY id`)
	checkMode("window", `SELECT id, lit_d, dyn_d, arr_d FROM (SELECT id, JSON_EXTRACT(_doc, '$._doc') AS lit_d, JSON_EXTRACT(_doc, p) AS dyn_d, _doc->>'_doc' AS arr_d, row_number() OVER (ORDER BY id) AS rn FROM doc_meta_keys) sub ORDER BY id`)
}

func TestDocLiteralPath_JSONExtractSlotShortcutPreservesDollarPrefixKey(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE slot_dollar_tbl (id INT PRIMARY KEY, a JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO slot_dollar_tbl (id, a) VALUES (1, '{"$b":"wanted","b":"other"}')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var directVal, winVal, aliasVal string
	var rn int64
	if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.a.$b') FROM slot_dollar_tbl`).Scan(&directVal); err != nil {
		t.Fatalf("direct JSON_EXTRACT $.a.$b: %v", err)
	}
	if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.a.$b'), row_number() OVER () FROM slot_dollar_tbl`).Scan(&winVal, &rn); err != nil {
		t.Fatalf("window JSON_EXTRACT $.a.$b: %v", err)
	}
	if err := db.QueryRow(`SELECT JSON_EXTRACT(t, '$.a.$b'), row_number() OVER () FROM slot_dollar_tbl AS t`).Scan(&aliasVal, &rn); err != nil {
		t.Fatalf("window alias JSON_EXTRACT t $.a.$b: %v", err)
	}
	if directVal != "wanted" || winVal != "wanted" || aliasVal != "wanted" {
		t.Fatalf("$.a.$b got (direct=%q, win=%q, alias=%q), want all wanted", directVal, winVal, aliasVal)
	}
}

func TestDocLiteralPath_LookupJoinBackslashArrowKey(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE join_bslash_left (id INT PRIMARY KEY, label TEXT)`); err != nil {
		t.Fatalf("CREATE left: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO join_bslash_left (id, label) VALUES (1, 'L1')`); err != nil {
		t.Fatalf("INSERT left: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "join_bslash_right",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection right: %v", err)
	}
	rCol, err := mgr.OpenCollection("join_bslash_right")
	if err != nil {
		t.Fatalf("OpenCollection right: %v", err)
	}
	if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":1,"a\\b":"bslash_val","a\\\\b":"double_bslash"}`)); err != nil {
		t.Fatalf("Insert right: %v", err)
	}

	var got string
	if err := db.QueryRow(`
		SELECT r->>'a\b'
		FROM join_bslash_left AS l
		JOIN join_bslash_right AS r ON l.id = r.id
	`).Scan(&got); err != nil {
		t.Fatalf("JOIN r->>'a\\b': %v", err)
	}
	if got != "bslash_val" {
		t.Fatalf("JOIN r->>'a\\b' = %q, want bslash_val", got)
	}
}

func TestDocLiteralPath_BracketIndexOnArrayAndObjectTargets(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Direct literal SELECT on JSON array and JSON object.
	var litArr, litObj string
	if err := db.QueryRow(`SELECT '["first","second"]'->>'[0]', '{"[0]":"obj_zero"}'->>'[0]'`).Scan(&litArr, &litObj); err != nil {
		t.Fatalf("literal array/object '[0]': %v", err)
	}
	if litArr != "first" || litObj != "obj_zero" {
		t.Fatalf("literal '[0]' got (arr=%q, obj=%q), want (first, obj_zero)", litArr, litObj)
	}

	if _, err := db.Exec(`CREATE TABLE bracket_mix (id INT PRIMARY KEY, arr_json JSONB, obj_json JSONB, arr_txt TEXT, obj_txt TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO bracket_mix (id, arr_json, obj_json, arr_txt, obj_txt)
		VALUES (1, '["first","second"]', '{"[0]":"obj_zero"}', '["txt_first"]', '{"[0]":"txt_obj"}')
	`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Direct SELECT.
	var a1, o1, a2, o2 string
	if err := db.QueryRow(`
		SELECT arr_json->>'[0]', obj_json->>'[0]', arr_txt->>'[0]', obj_txt->>'[0]'
		FROM bracket_mix
	`).Scan(&a1, &o1, &a2, &o2); err != nil {
		t.Fatalf("direct bracket_mix: %v", err)
	}
	if a1 != "first" || o1 != "obj_zero" || a2 != "txt_first" || o2 != "txt_obj" {
		t.Fatalf("direct bracket_mix got (%q, %q, %q, %q)", a1, o1, a2, o2)
	}

	// In-memory / window SELECT.
	var rn int64
	if err := db.QueryRow(`
		SELECT arr_json->>'[0]', obj_json->>'[0]', arr_txt->>'[0]', obj_txt->>'[0]', row_number() OVER ()
		FROM bracket_mix
	`).Scan(&a1, &o1, &a2, &o2, &rn); err != nil {
		t.Fatalf("window bracket_mix: %v", err)
	}
	if a1 != "first" || o1 != "obj_zero" || a2 != "txt_first" || o2 != "txt_obj" || rn != 1 {
		t.Fatalf("window bracket_mix got (%q, %q, %q, %q, rn=%d)", a1, o1, a2, o2, rn)
	}
}

func TestDocLiteralPath_DeepChainedArrowsAndIntermediateAsText(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE deep_chain (id INT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO deep_chain (id, payload)
		VALUES (1, '{"a":{"b":{"c":{"d":{"e":{"f":"leaf"}}}}},"wrapped":"{\"inner\":\"ok\"}"}')
	`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var leaf, unwrapped string
	if err := db.QueryRow(`
		SELECT payload->'a'->'b'->'c'->'d'->'e'->>'f',
		       (payload->>'wrapped')->>'inner'
		FROM deep_chain
	`).Scan(&leaf, &unwrapped); err != nil {
		t.Fatalf("deep chain query: %v", err)
	}
	if leaf != "leaf" || unwrapped != "ok" {
		t.Fatalf("deep chain got (leaf=%q, unwrapped=%q), want (leaf, ok)", leaf, unwrapped)
	}
}

func TestDocLiteralPath_LookupJoinReservedArrowDoesNotLeakSyntheticID(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE join_id_left (id INT PRIMARY KEY)`); err != nil {
		t.Fatalf("CREATE left: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO join_id_left (id) VALUES (1), (2)`); err != nil {
		t.Fatalf("INSERT left: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "join_id_right",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection right: %v", err)
	}
	rCol, err := mgr.OpenCollection("join_id_right")
	if err != nil {
		t.Fatalf("OpenCollection right: %v", err)
	}
	// Row 1 has NO literal _id member in its JSON document (only storage key "store_1").
	// Row 2 HAS an explicit literal _id member ("literal_2") plus storage key "store_2".
	if _, err := rCol.Insert([]byte("store_1"), []byte(`{"id":1,"name":"no_lit_id"}`)); err != nil {
		t.Fatalf("Insert store_1: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_2"), []byte(`{"id":2,"_id":"literal_2","name":"has_lit_id"}`)); err != nil {
		t.Fatalf("Insert store_2: %v", err)
	}

	checkJoin := func(label, q string) {
		t.Helper()
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("%s query: %v", label, err)
		}
		defer func() { _ = rows.Close() }()
		count := 0
		for rows.Next() {
			var id int
			var colID, arrowID, extractID stdsql.NullString
			if err := rows.Scan(&id, &colID, &arrowID, &extractID); err != nil {
				t.Fatalf("%s scan: %v", label, err)
			}
			count++
			if id == 1 {
				if !colID.Valid || colID.String != "store_1" {
					t.Fatalf("%s row 1 r._id = %v, want store_1", label, colID)
				}
				if arrowID.Valid || extractID.Valid {
					t.Fatalf("%s row 1 (no literal _id) got arrow=%v extract=%v, want NULL", label, arrowID, extractID)
				}
			} else if id == 2 {
				if !arrowID.Valid || arrowID.String != "literal_2" || !extractID.Valid || extractID.String != "literal_2" {
					t.Fatalf("%s row 2 (literal _id) got arrow=%v extract=%v, want literal_2", label, arrowID, extractID)
				}
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows.Err: %v", label, err)
		}
		if count != 2 {
			t.Fatalf("%s row count = %d, want 2", label, count)
		}
	}

	// Direct lookup join path.
	checkJoin("lookup_join", `
		SELECT l.id, r._id, r->>'_id', JSON_EXTRACT(r, '$._id')
		FROM join_id_left AS l
		JOIN join_id_right AS r ON l.id = r.id
		ORDER BY l.id
	`)
	// In-memory join path (forced by window expression).
	checkJoin("window_join", `
		SELECT id, col_id, arr_id, ext_id FROM (
			SELECT l.id AS id, r._id AS col_id, r->>'_id' AS arr_id, JSON_EXTRACT(r, '$._id') AS ext_id,
			       row_number() OVER (ORDER BY l.id) AS rn
			FROM join_id_left AS l
			JOIN join_id_right AS r ON l.id = r.id
		) sub ORDER BY id
	`)
}

func TestDocLiteralPath_BackslashArrowKeysNoDoubleUnescape(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bslash_arrow_tbl (id INT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	// Row 1: single backslash key a\b only.
	// Row 2: colliding single backslash key a\b AND double backslash key a\\b.
	if _, err := db.Exec(`INSERT INTO bslash_arrow_tbl (id, payload) VALUES (1, '{"a\\b":"one"}'), (2, '{"a\\b":"one","a\\\\b":"two"}')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	rows, err := db.Query(`SELECT id, payload->>'a\b', payload->>'a\\b' FROM bslash_arrow_tbl ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT backslash arrow: %v", err)
	}
	defer func() { _ = rows.Close() }()
	seen := map[int]bool{}
	rowCount := 0
	for rows.Next() {
		var id int
		var single, double stdsql.NullString
		if err := rows.Scan(&id, &single, &double); err != nil {
			t.Fatalf("scan: %v", err)
		}
		seen[id] = true
		rowCount++
		if id == 1 {
			if !single.Valid || single.String != "one" || double.Valid {
				t.Fatalf("row 1 got single=%v double=%v, want (one, NULL)", single, double)
			}
		} else if id == 2 {
			if !single.Valid || single.String != "one" || !double.Valid || double.String != "two" {
				t.Fatalf("row 2 got single=%v double=%v, want (one, two)", single, double)
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if rowCount != 2 || !seen[1] || !seen[2] {
		t.Fatalf("got rowCount=%d seen=%v, want 2 rows with IDs 1 and 2", rowCount, seen)
	}
}

func TestDocLiteralPath_GroupedSlotBackslashTraversal(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE grp_bslash_tbl (id INT PRIMARY KEY, payload JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`
		INSERT INTO grp_bslash_tbl (id, payload)
		VALUES (1, '{"a\\b":{"x":"single_ok"},"a\\\\b":{"x":"double_ok"}}'),
		       (2, '{"a\\b":{"x":"single_ok"},"a\\\\b":{"x":"double_ok"}}')
	`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var singleVal, doubleVal string
	var cnt int64
	if err := db.QueryRow(`
		SELECT payload."a\b"->>'x', payload."a\\b"->>'x', COUNT(*)
		FROM grp_bslash_tbl
		GROUP BY payload
	`).Scan(&singleVal, &doubleVal, &cnt); err != nil {
		t.Fatalf("GROUP BY payload backslash traversal: %v", err)
	}
	if singleVal != "single_ok" || doubleVal != "double_ok" || cnt != 2 {
		t.Fatalf("got (%q, %q, cnt=%d), want (single_ok, double_ok, 2)", singleVal, doubleVal, cnt)
	}
}

func TestDocLiteralPath_LookupJoinRawDocAliasCollisionFree(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE join_col_left (id INT PRIMARY KEY, __join_raw_doc_r TEXT)`); err != nil {
		t.Fatalf("CREATE left: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO join_col_left (id, __join_raw_doc_r) VALUES (1, 'primary_col_value')`); err != nil {
		t.Fatalf("INSERT left: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "join_col_right",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection right: %v", err)
	}
	rCol, err := mgr.OpenCollection("join_col_right")
	if err != nil {
		t.Fatalf("OpenCollection right: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_r1"), []byte(`{"id":1,"name":"foreign_row"}`)); err != nil {
		t.Fatalf("Insert right: %v", err)
	}

	var leftCol string
	var rightArrowID stdsql.NullString
	var rightStorageID string
	if err := db.QueryRow(`
		SELECT l.__join_raw_doc_r, r->>'_id', r._id
		FROM join_col_left AS l
		JOIN join_col_right AS r ON l.id = r.id
	`).Scan(&leftCol, &rightArrowID, &rightStorageID); err != nil {
		t.Fatalf("SELECT collision-free raw join alias: %v", err)
	}
	if leftCol != "primary_col_value" {
		t.Fatalf("l.__join_raw_doc_r = %q, want primary_col_value (overwritten by raw join slot!)", leftCol)
	}
	if rightArrowID.Valid {
		t.Fatalf("r->>'_id' = %v, want NULL", rightArrowID)
	}
	if rightStorageID != "store_r1" {
		t.Fatalf("r._id = %q, want store_r1", rightStorageID)
	}
}

func TestDocLiteralPath_DerivedTableAndCTEReservedColumnNames(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	var arrowID, arrowDoc, arrowScore string
	var extID int64
	if err := db.QueryRow(`
		SELECT d->>'_id', d->>'_doc', d->>'_score', JSON_EXTRACT(d, '$._id')
		FROM (SELECT 1 AS _id, 'derived_doc' AS _doc, 9 AS _score) AS d
	`).Scan(&arrowID, &arrowDoc, &arrowScore, &extID); err != nil {
		t.Fatalf("derived table reserved columns: %v", err)
	}
	if arrowID != "1" || arrowDoc != "derived_doc" || arrowScore != "9" || extID != 1 {
		t.Fatalf("derived table got (%q, %q, %q, %d), want (1, derived_doc, 9, 1)", arrowID, arrowDoc, arrowScore, extID)
	}

	var cteID string
	if err := db.QueryRow(`
		WITH c AS (SELECT 42 AS _id)
		SELECT c->>'_id' FROM c
	`).Scan(&cteID); err != nil {
		t.Fatalf("CTE reserved column: %v", err)
	}
	if cteID != "42" {
		t.Fatalf("CTE c->>'_id' = %q, want 42", cteID)
	}
}

func TestDocLiteralPath_GroupedIntermediateJSONArrow(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE grouped_arrow_items (id BIGINT PRIMARY KEY, payload JSON)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO grouped_arrow_items (id, payload) VALUES (1, '{"a":{"b":"Paris","c\\d":"Lyon"}}'), (2, '{"a":{"b":"Paris","c\\d":"Lyon"}}'), (3, '{"a":{"b":"Berlin","c\\d":"Munich"}}')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	rows, err := db.Query(`
		SELECT payload->'a'->>'b', payload->'a'->>'c\d', COUNT(*)
		FROM grouped_arrow_items
		GROUP BY payload->'a'
		ORDER BY payload->'a'->>'b'
	`)
	if err != nil {
		t.Fatalf("GROUP BY payload->'a': %v", err)
	}
	defer func() { _ = rows.Close() }()

	type gotRow struct {
		city string
		esc  string
		cnt  int64
	}
	var got []gotRow
	for rows.Next() {
		var r gotRow
		if err := rows.Scan(&r.city, &r.esc, &r.cnt); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []gotRow{
		{city: "Berlin", esc: "Munich", cnt: 1},
		{city: "Paris", esc: "Lyon", cnt: 2},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row %d got %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestDocLiteralPath_JoinRawSlotNamespaceGroupByAndSchemalessReturning(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Schemaless primary collection field "__join_raw_doc_r" accessed via
	// arrow must NOT be shadowed by the hidden lookup raw-doc slot.
	for _, name := range []string{"sl_join_l", "sl_join_r"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	lCol, _ := mgr.OpenCollection("sl_join_l")
	rCol, _ := mgr.OpenCollection("sl_join_r")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"k":1,"__join_raw_doc_r":"primary_field_val"}`)); err != nil {
		t.Fatalf("insert left: %v", err)
	}
	if _, err := rCol.Insert([]byte("store_r1"), []byte(`{"k":1,"tag":"r_tag"}`)); err != nil {
		t.Fatalf("insert right: %v", err)
	}

	var leftArrow string
	var rightArrowID stdsql.NullString
	var rightStorageID string
	if err := db.QueryRow(`
		SELECT l->>'__join_raw_doc_r', r->>'_id', r._id
		FROM sl_join_l AS l
		JOIN sl_join_r AS r ON l.k = r.k
	`).Scan(&leftArrow, &rightArrowID, &rightStorageID); err != nil {
		t.Fatalf("schemaless join arrow: %v", err)
	}
	if leftArrow != "primary_field_val" {
		t.Fatalf("l->>'__join_raw_doc_r' = %q, want primary_field_val", leftArrow)
	}
	if rightArrowID.Valid {
		t.Fatalf("ungrouped r->>'_id' = %v, want NULL", rightArrowID)
	}
	if rightStorageID != "store_r1" {
		t.Fatalf("ungrouped r._id = %q, want store_r1", rightStorageID)
	}

	// 2. Grouping by the join alias (GROUP BY r) must still keep r->>'_id' NULL
	// while r._id preserves the storage ID.
	var grpArrowID, grpExtractID stdsql.NullString
	var grpStorageID string
	var grpCnt int64
	if err := db.QueryRow(`
		SELECT r->>'_id', JSON_EXTRACT(r, '$._id'), r._id, COUNT(*)
		FROM sl_join_l AS l
		JOIN sl_join_r AS r ON l.k = r.k
		GROUP BY r
	`).Scan(&grpArrowID, &grpExtractID, &grpStorageID, &grpCnt); err != nil {
		t.Fatalf("GROUP BY r: %v", err)
	}
	if grpArrowID.Valid || grpExtractID.Valid {
		t.Fatalf("GROUP BY r literal _id leaked storage ID: arrow=%v extract=%v", grpArrowID, grpExtractID)
	}
	if grpStorageID != "store_r1" || grpCnt != 1 {
		t.Fatalf("GROUP BY r got (r._id=%q, cnt=%d), want (store_r1, 1)", grpStorageID, grpCnt)
	}

	// 3. Schemaless INSERT RETURNING keeps synthetic _doc visible for RETURNING *
	// while _doc->>'_id' reads the literal document member (NULL), not storage _id.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sl_ret",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection sl_ret: %v", err)
	}
	var retArrowID stdsql.NullString
	var retID, retDoc string
	if err := db.QueryRow(`
		INSERT INTO sl_ret (_id, _doc) VALUES ('store_ret_1', '{"city":"Oslo"}')
		RETURNING _doc->>'_id', *
	`).Scan(&retArrowID, &retID, &retDoc); err != nil {
		t.Fatalf("schemaless INSERT RETURNING: %v", err)
	}
	if retArrowID.Valid {
		t.Fatalf("RETURNING _doc->>'_id' = %v, want NULL (must not leak storage _id)", retArrowID)
	}
	if retID != "store_ret_1" || !strings.Contains(retDoc, "Oslo") {
		t.Fatalf("RETURNING * got (_id=%q, _doc=%q), want (store_ret_1, Oslo)", retID, retDoc)
	}
}

func TestDocLiteralPath_FlattenedArrowChainContinuesThroughJSONStrings(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE arrow_nested_json_str (id INT, payload TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(
		`INSERT INTO arrow_nested_json_str (id, payload) VALUES (1, '{"a":"{\"b\":\"Paris\",\"arr\":\"[\\\"x\\\",\\\"y\\\"]\"}"}')`,
	); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var city, arrItem string
	if err := db.QueryRow(`SELECT payload->'a'->>'b', payload->'a'->'arr'->>'[1]' FROM arrow_nested_json_str WHERE id = 1`).Scan(&city, &arrItem); err != nil {
		t.Fatalf("SELECT flattened nested JSON string chain: %v", err)
	}
	if city != "Paris" || arrItem != "y" {
		t.Fatalf("got (city=%q, arrItem=%q), want (Paris, y)", city, arrItem)
	}
}

func TestDocLiteralPath_ReturningDerivedRealDocColumnAndLiteralDocMember(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. UPDATE ... FROM derived source with real _id and _doc columns must NOT
	// classify the hidden FROM _doc column as synthetic.
	if _, err := db.Exec(`CREATE TABLE b1target (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatalf("CREATE b1target: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO b1target (id, v) VALUES (1, 0)`); err != nil {
		t.Fatalf("INSERT b1target: %v", err)
	}
	var gotArrow, gotExtract int
	if err := db.QueryRow(`
		UPDATE b1target SET v = 1
		FROM (SELECT 42 AS _id, 'not_json' AS _doc) AS d
		WHERE b1target.id = 1
		RETURNING d->>'_id', JSON_EXTRACT(d, '$._id')
	`).Scan(&gotArrow, &gotExtract); err != nil {
		t.Fatalf("UPDATE FROM derived _id/_doc RETURNING: %v", err)
	}
	if gotArrow != 42 || gotExtract != 42 {
		t.Fatalf("got (d->>'_id'=%d, JSON_EXTRACT=%d), want (42, 42)", gotArrow, gotExtract)
	}

	// 2. Schemaless document with a literal "_doc" member and no "_id" member
	// still marks the raw payload _doc slot synthetic so _doc->>'_id' is NULL
	// while _doc->>'_doc' returns the literal member.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "sl_lit_doc_ret",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection sl_lit_doc_ret: %v", err)
	}
	var litID, litDoc stdsql.NullString
	if err := db.QueryRow(`
		INSERT INTO sl_lit_doc_ret (_id, _doc) VALUES ('store_99', '{"_doc":"inner_val"}')
		RETURNING _doc->>'_id', _doc->>'_doc'
	`).Scan(&litID, &litDoc); err != nil {
		t.Fatalf("schemaless literal _doc INSERT RETURNING: %v", err)
	}
	if litID.Valid || !litDoc.Valid || litDoc.String != "inner_val" {
		t.Fatalf("got (_doc->>'_id'=%v, _doc->>'_doc'=%v), want (NULL, inner_val)", litID, litDoc)
	}

	// 3. Transactional mem-table window query over a schemaless document with
	// a literal "_doc" member preserves the stored "_doc" column in SELECT *
	// and explicit _doc projections while keeping document-root JSON operations
	// (t->>'_doc', t->>'_id', doc->>'_doc') inspecting the full raw document.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	var txLitDoc, txLitID, txStoredDoc stdsql.NullString
	var rn int
	if err := tx.QueryRow(`
		SELECT t->>'_doc', t->>'_id', _doc, ROW_NUMBER() OVER ()
		FROM sl_lit_doc_ret AS t
	`).Scan(&txLitDoc, &txLitID, &txStoredDoc, &rn); err != nil {
		t.Fatalf("tx window query on schemaless literal _doc: %v", err)
	}
	if !txLitDoc.Valid || txLitDoc.String != "inner_val" || txLitID.Valid || !txStoredDoc.Valid || txStoredDoc.String != "inner_val" || rn != 1 {
		t.Fatalf("tx window query got (t->>'_doc'=%v, t->>'_id'=%v, _doc=%v, rn=%d), want (inner_val, NULL, inner_val, 1)", txLitDoc, txLitID, txStoredDoc, rn)
	}
	starRows, err := tx.Query(`WITH w AS (SELECT * FROM sl_lit_doc_ret) SELECT * FROM w`)
	if err != nil {
		t.Fatalf("tx CTE SELECT * on schemaless literal _doc: %v", err)
	}
	starCols, err := starRows.Columns()
	if err != nil {
		t.Fatalf("Columns: %v", err)
	}
	_ = starRows.Close()
	hasStoredDocCol := false
	for _, cn := range starCols {
		if cn == "_doc" {
			hasStoredDocCol = true
		}
	}
	if !hasStoredDocCol {
		t.Fatalf("materialized SELECT * dropped stored _doc column: cols=%v", starCols)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// 4. DELETE ... USING with schemaless USING source containing literal "_doc"
	// member must preserve syntheticDocCols on the DML join schema so
	// d->>'_doc' extracts "inner_val" rather than returning the whole document.
	res, err := db.Exec(`DELETE FROM b1target USING sl_lit_doc_ret AS d WHERE d->>'_doc' = 'inner_val'`)
	if err != nil {
		t.Fatalf("DELETE USING schemaless source literal _doc: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("DELETE USING source rows affected = (%d, %v), want (1, nil)", n, err)
	}

	// 5. DELETE ... USING with schemaless target containing literal "_doc"
	// member must preserve target syntheticDocCols on the DML join schema so
	// t->>'_doc' extracts "inner_val" rather than returning the whole document.
	res, err = db.Exec(`DELETE FROM sl_lit_doc_ret AS t USING (SELECT 1 AS k) AS s WHERE t->>'_doc' = 'inner_val'`)
	if err != nil {
		t.Fatalf("DELETE USING schemaless target literal _doc: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("DELETE USING target rows affected = (%d, %v), want (1, nil)", n, err)
	}
}

func TestDocLiteralPath_LookupGroupByRawDocDoesNotSplitAndAliasPreservesRaw(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "lg_left",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection lg_left: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "lg_right",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection lg_right: %v", err)
	}
	lCol, _ := mgr.OpenCollection("lg_left")
	rCol, _ := mgr.OpenCollection("lg_right")
	// Two foreign docs that produce identical ordinary lookup objects ({"_id":"a","k":1})
	// even though one has no stored "_id" and one has literal "_id":"a".
	if _, err := rCol.Insert([]byte("a"), []byte(`{"k":1}`)); err != nil {
		t.Fatalf("Insert r a: %v", err)
	}
	if _, err := rCol.Insert([]byte("b"), []byte(`{"k":1,"_id":"a"}`)); err != nil {
		t.Fatalf("Insert r b: %v", err)
	}
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"fk":"a"}`)); err != nil {
		t.Fatalf("Insert l1: %v", err)
	}
	if _, err := lCol.Insert([]byte("l2"), []byte(`{"fk":"b"}`)); err != nil {
		t.Fatalf("Insert l2: %v", err)
	}

	// 1. GROUP BY r with JSON_EXTRACT(r, '$._id') must NOT split the single count-2 group.
	rows, err := db.Query(`
		SELECT COUNT(*), JSON_EXTRACT(r, '$._id')
		FROM lg_left AS l
		INNER JOIN lg_right AS r ON l.fk = r._id
		GROUP BY r
	`)
	if err != nil {
		t.Fatalf("GROUP BY r with JSON_EXTRACT: %v", err)
	}
	defer func() { _ = rows.Close() }()
	var counts []int64
	for rows.Next() {
		var cnt int64
		var rawID stdsql.NullString
		if err := rows.Scan(&cnt, &rawID); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		counts = append(counts, cnt)
	}
	if len(counts) != 1 || counts[0] != 2 {
		t.Fatalf("GROUP BY r counts = %v, want single merged group [2]", counts)
	}

	// 2. SELECT r AS rr ... GROUP BY rr HAVING JSON_EXTRACT(rr, '$._id') IS NOT NULL
	// must inspect the raw document (not synthetic storage _id) for groups where
	// the foreign doc lacks a stored _id.
	if _, err := rCol.Insert([]byte("c"), []byte(`{"k":99}`)); err != nil {
		t.Fatalf("Insert r c: %v", err)
	}
	if _, err := lCol.Insert([]byte("l3"), []byte(`{"fk":"c"}`)); err != nil {
		t.Fatalf("Insert l3: %v", err)
	}
	var kept int64
	if err := db.QueryRow(`
		SELECT COUNT(*) FROM (
			SELECT r AS rr, COUNT(*) AS c
			FROM lg_left AS l
			INNER JOIN lg_right AS r ON l.fk = r._id
			WHERE l.fk = 'c'
			GROUP BY rr
			HAVING JSON_EXTRACT(rr, '$._id') IS NOT NULL OR rr->>'_id' IS NOT NULL
		) AS sub
	`).Scan(&kept); err != nil {
		t.Fatalf("GROUP BY rr HAVING JSON_EXTRACT(rr, '$._id'): %v", err)
	}
	if kept != 0 {
		t.Fatalf("GROUP BY rr HAVING JSON_EXTRACT/arrow kept %d groups, want 0 (doc c has no stored _id)", kept)
	}

	// 3. Materialized JSON_EXTRACT must NOT reparse intermediate JSON strings
	// inside nested objects (unlike ->/->> arrow chains).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "je_strict_str",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection je_strict_str: %v", err)
	}
	sCol, _ := mgr.OpenCollection("je_strict_str")
	if _, err := sCol.Insert([]byte("s1"), []byte(`{"a":{"b":"{\"c\":1}"}}`)); err != nil {
		t.Fatalf("Insert s1: %v", err)
	}
	var jeRoot, jeDoc stdsql.NullString
	var jeRN int
	if err := db.QueryRow(`
		SELECT JSON_EXTRACT(t, '$.a.b.c'), JSON_EXTRACT(_doc, '$.a.b.c'), ROW_NUMBER() OVER ()
		FROM je_strict_str AS t
	`).Scan(&jeRoot, &jeDoc, &jeRN); err != nil {
		t.Fatalf("materialized strict JSON_EXTRACT: %v", err)
	}
	if jeRoot.Valid || jeDoc.Valid || jeRN != 1 {
		t.Fatalf("materialized JSON_EXTRACT reparsed intermediate string: root=%v doc=%v rn=%d, want (NULL, NULL, 1)", jeRoot, jeDoc, jeRN)
	}
}

func TestDocLiteralPath_BoundNULPathAndBSONLookupRawDocProjectionAndMemRawSlotIsolation(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Bound NUL-prefixed JSON path matching Lookup.RawDocAs must NOT collide
	// with the hidden lookup raw-document slot.
	for _, name := range []string{"nul_left", "nul_right"} {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    name,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
	}
	nlCol, _ := mgr.OpenCollection("nul_left")
	nrCol, _ := mgr.OpenCollection("nul_right")
	if _, err := nlCol.Insert([]byte("l1"), []byte(`{"fk":"r1","val":"left_v"}`)); err != nil {
		t.Fatalf("Insert nul_left: %v", err)
	}
	if _, err := nrCol.Insert([]byte("r1"), []byte(`{"secret":"right_doc"}`)); err != nil {
		t.Fatalf("Insert nul_right: %v", err)
	}
	var gotNul, gotRID stdsql.NullString
	if err := db.QueryRow(
		`SELECT JSON_EXTRACT(l, ?), r->>'_id' FROM nul_left AS l INNER JOIN nul_right AS r ON l.fk = r._id`,
		"$.\x00__join_raw_doc_r",
	).Scan(&gotNul, &gotRID); err != nil {
		t.Fatalf("bound NUL path join query: %v", err)
	}
	if gotNul.Valid {
		t.Fatalf("JSON_EXTRACT(l, '$.\\x00__join_raw_doc_r') = %q, want NULL (must not read joined raw doc)", gotNul.String)
	}
	if gotRID.Valid {
		t.Fatalf("r->>'_id' = %q, want NULL (no stored _id in nul_right)", gotRID.String)
	}

	// 2. Projected lookup arrow on a BSON foreign collection containing an
	// unrelated non-int64 Decimal128 member must NOT fail (both unindexed and indexed).
	for _, indexed := range []bool{false, true} {
		suffix := "unindexed"
		if indexed {
			suffix = "indexed"
		}
		lName := "bson_dec_l_" + suffix
		rName := "bson_dec_r_" + suffix
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    lName,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", lName, err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    rName,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection %s: %v", rName, err)
		}
		if indexed {
			if _, err := db.Exec(`CREATE INDEX idx_k_` + suffix + ` ON ` + rName + ` (k)`); err != nil {
				t.Fatalf("CREATE INDEX %s: %v", rName, err)
			}
		}
		lc, _ := mgr.OpenCollection(lName)
		rc, _ := mgr.OpenCollection(rName)
		_, _ = lc.Insert([]byte("a"), []byte(`{"k":1}`))
		_, _ = lc.Insert([]byte("b"), []byte(`{"k":2}`))

		dec15, err := bson.ParseDecimal128("1.5")
		if err != nil {
			t.Fatalf("ParseDecimal128: %v", err)
		}
		bDoc1, err := bson.Marshal(bson.D{
			{Key: "k", Value: int64(1)},
			{Key: "amount", Value: dec15},
		})
		if err != nil {
			t.Fatalf("bson.Marshal doc1: %v", err)
		}
		bDoc2, err := bson.Marshal(bson.D{
			{Key: "k", Value: int64(2)},
			{Key: "_score", Value: "lit_score"},
			{Key: "amount", Value: dec15},
		})
		if err != nil {
			t.Fatalf("bson.Marshal doc2: %v", err)
		}
		if _, err := rc.Insert([]byte("rb1"), bDoc1); err != nil {
			t.Fatalf("Insert rb1: %v", err)
		}
		if _, err := rc.Insert([]byte("rb2"), bDoc2); err != nil {
			t.Fatalf("Insert rb2: %v", err)
		}

		rows, err := db.Query(`SELECT l.k, r->>'_score' FROM ` + lName + ` AS l INNER JOIN ` + rName + ` AS r ON l.k = r.k ORDER BY l.k`)
		if err != nil {
			t.Fatalf("BSON lookup (%s) query: %v", suffix, err)
		}
		var scores []stdsql.NullString
		for rows.Next() {
			var k int64
			var sc stdsql.NullString
			if err := rows.Scan(&k, &sc); err != nil {
				_ = rows.Close()
				t.Fatalf("BSON lookup (%s) scan: %v", suffix, err)
			}
			scores = append(scores, sc)
		}
		_ = rows.Close()
		if len(scores) != 2 || scores[0].Valid || !scores[1].Valid || scores[1].String != "lit_score" {
			t.Fatalf("BSON lookup (%s) scores = %+v, want [NULL, 'lit_score']", suffix, scores)
		}
	}

	// 3. In-memory raw-document slot isolation from user JSON field index:
	// test both a bound path matching "\x00__raw_doc" when absent AND a stored
	// JSON member literally named "\x00__raw_doc" (both window/in-mem and tx).
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "mem_raw_iso",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection mem_raw_iso: %v", err)
	}
	mCol, _ := mgr.OpenCollection("mem_raw_iso")
	if _, err := mCol.Insert([]byte("m1"), []byte(`{"_doc":"stored_doc_1","k":1}`)); err != nil {
		t.Fatalf("Insert m1: %v", err)
	}
	if _, err := mCol.Insert([]byte("m2"), []byte(`{"_doc":"stored_doc_2","\u0000__raw_doc":"user_nul_val","k":2}`)); err != nil {
		t.Fatalf("Insert m2: %v", err)
	}

	checkMemRawIso := func(label string, queryFn func(string, ...any) (*stdsql.Rows, error)) {
		t.Helper()
		rows, err := queryFn(
			`SELECT k, JSON_EXTRACT(t, ?), t->>'_id', ROW_NUMBER() OVER (ORDER BY k) FROM mem_raw_iso AS t ORDER BY k`,
			"$.\x00__raw_doc",
		)
		if err != nil {
			t.Fatalf("%s query: %v", label, err)
		}
		defer func() { _ = rows.Close() }()
		type rec struct {
			k   int64
			raw stdsql.NullString
			id  stdsql.NullString
			rn  int64
		}
		var got []rec
		for rows.Next() {
			var r rec
			if err := rows.Scan(&r.k, &r.raw, &r.id, &r.rn); err != nil {
				t.Fatalf("%s scan: %v", label, err)
			}
			got = append(got, r)
		}
		if len(got) != 2 {
			t.Fatalf("%s len = %d, want 2", label, len(got))
		}
		if got[0].raw.Valid || got[0].id.Valid {
			t.Fatalf("%s row0 = %+v, want raw=NULL id=NULL", label, got[0])
		}
		if !got[1].raw.Valid || got[1].raw.String != "user_nul_val" || got[1].id.Valid {
			t.Fatalf("%s row1 = %+v, want raw=user_nul_val id=NULL", label, got[1])
		}
	}

	checkMemRawIso("direct_window", db.Query)
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("db.Begin: %v", err)
	}
	checkMemRawIso("tx_window", tx.Query)
	_ = tx.Rollback()
}

func TestDocLiteralPath_EscapedStructuredProjectionsAndStrictSlotNoStringReparse(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Escaped structured values (objects & arrays) under literal dotted and
	// backslash-containing columns in both SELECT (direct + memTable) and RETURNING.
	declaredCols := []string{"id", "a.b", `a\b`}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "esc_struct_doc",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &declaredCols,
		},
	}); err != nil {
		t.Fatalf("CreateCollection esc_struct_doc: %v", err)
	}
	scol, _ := mgr.OpenCollection("esc_struct_doc")
	if _, err := scol.Insert([]byte("s1"), []byte(`{"id":1,"a.b":{"nested":42},"a\\b":[10,20],"a":{"b":{"nested":999}}}`)); err != nil {
		t.Fatalf("Insert s1: %v", err)
	}

	var gotDot, gotBS string
	if err := db.QueryRow(`SELECT "a.b", "a\b" FROM esc_struct_doc WHERE id = 1`).Scan(&gotDot, &gotBS); err != nil {
		t.Fatalf("SELECT escaped structured cols: %v", err)
	}
	if !strings.Contains(gotDot, "42") || strings.Contains(gotDot, "999") {
		t.Fatalf("SELECT \"a.b\" = %q, want object containing 42 (not nested 999)", gotDot)
	}
	if !strings.Contains(gotBS, "10") || !strings.Contains(gotBS, "20") {
		t.Fatalf("SELECT \"a\\b\" = %q, want array [10,20]", gotBS)
	}

	// Window / memTable declared-schema loader path.
	var winDot, winBS string
	var rn int64
	if err := db.QueryRow(`SELECT "a.b", "a\b", ROW_NUMBER() OVER (ORDER BY id) FROM esc_struct_doc`).Scan(&winDot, &winBS, &rn); err != nil {
		t.Fatalf("window SELECT escaped structured cols: %v", err)
	}
	if !strings.Contains(winDot, "42") || strings.Contains(winDot, "999") || !strings.Contains(winBS, "10") || rn != 1 {
		t.Fatalf("window SELECT = (%q, %q, %d), want (42-obj, [10,20], 1)", winDot, winBS, rn)
	}

	// RETURNING path on DELETE.
	var retDot, retBS string
	if err := db.QueryRow(`DELETE FROM esc_struct_doc WHERE id = 1 RETURNING "a.b", "a\b"`).Scan(&retDot, &retBS); err != nil {
		t.Fatalf("DELETE RETURNING escaped structured cols: %v", err)
	}
	if !strings.Contains(retDot, "42") || strings.Contains(retDot, "999") || !strings.Contains(retBS, "10") {
		t.Fatalf("DELETE RETURNING = (%q, %q), want (42-obj, [10,20])", retDot, retBS)
	}

	// 2. Strict slot shortcut must NOT reparse a JSON string stored in column `a`
	// as a JSON object when evaluating JSON_EXTRACT(d, '$.a.b') or JSON_EXTRACT(_doc, '$.a.b').
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "strict_slot_str",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection strict_slot_str: %v", err)
	}
	strCol, _ := mgr.OpenCollection("strict_slot_str")
	// Row 1: `a` is a string whose content looks like JSON `{"b":1}` -> $.a.b MUST be NULL.
	// Row 2: `a` is an actual JSON object `{"b":2}` -> $.a.b MUST be 2.
	if _, err := strCol.Insert([]byte("r1"), []byte(`{"id":1,"a":"{\"b\":1}"}`)); err != nil {
		t.Fatalf("Insert r1: %v", err)
	}
	if _, err := strCol.Insert([]byte("r2"), []byte(`{"id":2,"a":{"b":2}}`)); err != nil {
		t.Fatalf("Insert r2: %v", err)
	}

	// Test both qualified-root (d) and _doc shortcut forms via window/memTable
	// as well as a CTE that projects `a` without `_doc` (exercising the no-_doc
	// JSON_EXTRACT_KEYS_STRICT fallback directly).
	queries := []struct {
		name string
		sql  string
	}{
		{
			name: "qualified_root_window",
			sql:  `SELECT id, JSON_EXTRACT(d, '$.a.b'), ROW_NUMBER() OVER (ORDER BY id) FROM strict_slot_str AS d ORDER BY id`,
		},
		{
			name: "doc_root_window",
			sql:  `SELECT id, JSON_EXTRACT(_doc, '$.a.b'), ROW_NUMBER() OVER (ORDER BY id) FROM strict_slot_str ORDER BY id`,
		},
		{
			name: "cte_without_doc_slot",
			sql:  `WITH s AS (SELECT id, a FROM strict_slot_str) SELECT id, JSON_EXTRACT(s, '$.a.b'), ROW_NUMBER() OVER (ORDER BY id) FROM s ORDER BY id`,
		},
	}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := db.Query(tc.sql)
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer func() { _ = rows.Close() }()
			type rec struct {
				id  int64
				val stdsql.NullInt64
				rn  int64
			}
			var got []rec
			for rows.Next() {
				var r rec
				if err := rows.Scan(&r.id, &r.val, &r.rn); err != nil {
					t.Fatalf("scan: %v", err)
				}
				got = append(got, r)
			}
			if len(got) != 2 {
				t.Fatalf("len=%d want 2", len(got))
			}
			if got[0].id != 1 || got[0].val.Valid {
				t.Fatalf("row0 (string a) = %+v, want id=1 val=NULL", got[0])
			}
			if got[1].id != 2 || !got[1].val.Valid || got[1].val.Int64 != 2 {
				t.Fatalf("row1 (object a) = %+v, want id=2 val=2", got[1])
			}
		})
	}
}

func TestDocLiteralPath_ForeignQualifierPrecedesLiteralPrimaryRowSchemaColumn(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Primary table created via collections API with a declared column literally
	// named "r.score" alongside a joined table aliased as `r` with column `score`.
	declaredCols := []string{"id", "fk", "r.score"}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "lit_join_items",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &declaredCols,
		},
	}); err != nil {
		t.Fatalf("CreateCollection lit_join_items: %v", err)
	}
	lCol, _ := mgr.OpenCollection("lit_join_items")
	if _, err := lCol.Insert([]byte("i1"), []byte(`{"id":1,"fk":10,"r.score":999}`)); err != nil {
		t.Fatalf("Insert lit_join_items: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE lit_join_scores (id INT PRIMARY KEY, score INT)`); err != nil {
		t.Fatalf("CREATE TABLE lit_join_scores: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO lit_join_scores (id, score) VALUES (10, 42)`); err != nil {
		t.Fatalf("INSERT lit_join_scores: %v", err)
	}

	// Arithmetic expression `r.score + 0` reaches resolveIdentProjectorPath and
	// must read the foreign table's `score` (42), while quoted `"r.score" + 0`
	// reads the primary table's literal `"r.score"` column (999).
	var foreignScore, primaryLitScore int64
	if err := db.QueryRow(`
		SELECT r.score + 0, "r.score" + 0
		FROM lit_join_items AS l
		JOIN lit_join_scores AS r ON l.fk = r.id
	`).Scan(&foreignScore, &primaryLitScore); err != nil {
		t.Fatalf("JOIN SELECT r.score + 0: %v", err)
	}
	if foreignScore != 42 || primaryLitScore != 999 {
		t.Fatalf("got (foreign=%d, primaryLit=%d), want (42, 999)", foreignScore, primaryLitScore)
	}
}

func TestDocLiteralPath_GroupedJSONAndUnnestDoNotProjectorEscapeBackslashKeys(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Object containing BOTH single-backslash key "a\b" AND double-backslash key
	// "a\\b": projector-escaping on grouped JSON values or UNNEST elements would
	// mistakenly match "a\\b" instead of "a\b".
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bs_grp_unnest",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection bs_grp_unnest: %v", err)
	}
	col, _ := mgr.OpenCollection("bs_grp_unnest")
	if _, err := col.Insert([]byte("d1"), []byte(`{"id":1,"obj":{"a\\b":"one_bs","a\\\\b":"two_bs"},"arr":[{"a\\b":"u_one_bs","a\\\\b":"u_two_bs"}]}`)); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}

	// 1. Grouped JSON key: both JSON_EXTRACT and ->> must return "one_bs".
	var grpExtract, grpArrow string
	if err := db.QueryRow(`SELECT JSON_EXTRACT(obj, '$.a\b'), obj->>'a\b' FROM bs_grp_unnest GROUP BY obj`).Scan(&grpExtract, &grpArrow); err != nil {
		t.Fatalf("GROUP BY obj JSON extract/arrow: %v", err)
	}
	if grpExtract != "one_bs" || grpArrow != "one_bs" {
		t.Fatalf("GROUP BY obj = (extract=%q, arrow=%q), want (one_bs, one_bs)", grpExtract, grpArrow)
	}

	// 2. UNNEST element: both JSON_EXTRACT and ->> must return "u_one_bs".
	var unnestExtract, unnestArrow string
	if err := db.QueryRow(`SELECT JSON_EXTRACT(el, '$.a\b'), el->>'a\b' FROM bs_grp_unnest, UNNEST(arr) AS el`).Scan(&unnestExtract, &unnestArrow); err != nil {
		t.Fatalf("UNNEST el JSON extract/arrow: %v", err)
	}
	if unnestExtract != "u_one_bs" || unnestArrow != "u_one_bs" {
		t.Fatalf("UNNEST el = (extract=%q, arrow=%q), want (u_one_bs, u_one_bs)", unnestExtract, unnestArrow)
	}
}

func TestDocLiteralPath_NestedJSONDistinctFromQuotedDottedColumnAndJoinBoundaries(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Both `payload` and `"payload.child"` are declared columns.
	//    `payload.child->>'name'` must traverse nested `payload -> child -> name`,
	//    while `"payload.child"->>'name'` reads the literal dotted column.
	payloadCols := []string{"id", "payload", "payload.child"}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "nested_vs_dotted",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &payloadCols,
		},
	}); err != nil {
		t.Fatalf("CreateCollection nested_vs_dotted: %v", err)
	}
	pCol, _ := mgr.OpenCollection("nested_vs_dotted")
	if _, err := pCol.Insert([]byte("p1"), []byte(`{"id":1,"payload":{"child":{"name":"nested_val"}},"payload.child":{"name":"literal_val"}}`)); err != nil {
		t.Fatalf("Insert nested_vs_dotted: %v", err)
	}
	var nestedName, literalName string
	if err := db.QueryRow(`SELECT payload.child->>'name', "payload.child"->>'name' FROM nested_vs_dotted`).Scan(&nestedName, &literalName); err != nil {
		t.Fatalf("SELECT nested vs literal dotted column: %v", err)
	}
	if nestedName != "nested_val" || literalName != "literal_val" {
		t.Fatalf("got (nested=%q, literal=%q), want (nested_val, literal_val)", nestedName, literalName)
	}

	// 2. JOIN where joined doc has BOTH literal `"a.b"` and nested `a.b`, and
	//    left table has BOTH `fk` and literal `"r.score"` alongside joined `r.score`.
	leftCols := []string{"id", "fk", "r.score"}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "join_bound_left",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &leftCols,
		},
	}); err != nil {
		t.Fatalf("CreateCollection join_bound_left: %v", err)
	}
	lCol, _ := mgr.OpenCollection("join_bound_left")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"id":1,"fk":10,"r.score":100}`)); err != nil {
		t.Fatalf("Insert l1: %v", err)
	}
	if _, err := lCol.Insert([]byte("l2"), []byte(`{"id":2,"fk":10,"r.score":200}`)); err != nil {
		t.Fatalf("Insert l2: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "join_bound_right",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection join_bound_right: %v", err)
	}
	rCol, _ := mgr.OpenCollection("join_bound_right")
	if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":10,"score":7,"a.b":55,"a":{"b":3}}`)); err != nil {
		t.Fatalf("Insert r1: %v", err)
	}

	// 2a. Quoted foreign field `r."a.b"` vs nested foreign path `r.a.b` in expressions.
	var litForeign, nestedForeign int64
	if err := db.QueryRow(`
		SELECT r."a.b" + 0, r.a.b + 0
		FROM join_bound_left AS l
		JOIN join_bound_right AS r ON l.fk = r.id
		WHERE l.id = 1
	`).Scan(&litForeign, &nestedForeign); err != nil {
		t.Fatalf("JOIN SELECT r.\"a.b\" + 0, r.a.b + 0: %v", err)
	}
	if litForeign != 55 || nestedForeign != 3 {
		t.Fatalf("got (r.\"a.b\"=%d, r.a.b=%d), want (55, 3)", litForeign, nestedForeign)
	}

	// 2b. Segment-aware GROUP BY and SUM deduplication on compiled executor.
	rows, err := db.Query(`
		SELECT r.score, "r.score", SUM(r.score), SUM("r.score")
		FROM join_bound_left AS l
		JOIN join_bound_right AS r ON l.fk = r.id
		GROUP BY r.score, "r.score"
		ORDER BY "r.score" ASC
	`)
	if err != nil {
		t.Fatalf("GROUP BY r.score, \"r.score\": %v", err)
	}
	defer rows.Close()
	type grpRow struct{ rScore, lLit, sumR, sumLit int64 }
	var got []grpRow
	for rows.Next() {
		var gr grpRow
		if err := rows.Scan(&gr.rScore, &gr.lLit, &gr.sumR, &gr.sumLit); err != nil {
			t.Fatalf("scan grouped row: %v", err)
		}
		got = append(got, gr)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []grpRow{{7, 100, 7, 100}, {7, 200, 7, 200}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("GROUP BY r.score, \"r.score\" = %+v, want %+v", got, want)
	}

	// 2c. Segment-aware aggregate deduplication in extended executor (STRING_AGG forces extended agg path).
	var extSumR, extSumLit int64
	var extAggR, extAggLit string
	if err := db.QueryRow(`
		SELECT SUM(r.score), SUM("r.score"),
		       STRING_AGG(CAST(r.score AS TEXT), ',' ORDER BY l.id),
		       STRING_AGG(CAST("r.score" AS TEXT), ',' ORDER BY l.id)
		FROM join_bound_left AS l
		JOIN join_bound_right AS r ON l.fk = r.id
	`).Scan(&extSumR, &extSumLit, &extAggR, &extAggLit); err != nil {
		t.Fatalf("extended executor SUM/STRING_AGG(r.score vs \"r.score\"): %v", err)
	}
	if extSumR != 14 || extSumLit != 300 || extAggR != "7,7" || extAggLit != "100,200" {
		t.Fatalf("extended executor got (sumR=%d, sumLit=%d, aggR=%q, aggLit=%q), want (14, 300, \"7,7\", \"100,200\")",
			extSumR, extSumLit, extAggR, extAggLit)
	}
}

func TestDocLiteralPath_JoinDirectProjOnKeyQualifierPrecedenceAndBareForeign(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Create lhs and rhs where rhs has BOTH literal "a.b" and nested {"a":{"b":...}}
	// with distinct values, and lhs has a local field named `rhs` holding {"a.b":...}
	// and {"a":{"b":...}} as well as literal "a.b" and nested {"a":{"b":...}}.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "jlit_lhs",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection jlit_lhs: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "jlit_rhs",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection jlit_rhs: %v", err)
	}
	lCol, _ := mgr.OpenCollection("jlit_lhs")
	rCol, _ := mgr.OpenCollection("jlit_rhs")
	if _, err := lCol.Insert([]byte("l1"), []byte(`{"id":1,"fk":100,"a.b":100,"a":{"b":999},"jlit_rhs":{"a.b":"local_lit_1","a":{"b":"local_nested_1"}},"tag":"lhs_1"}`)); err != nil {
		t.Fatalf("Insert l1: %v", err)
	}
	if _, err := lCol.Insert([]byte("l2"), []byte(`{"id":2,"fk":200,"a.b":200,"a":{"b":999},"jlit_rhs":{"a.b":"local_lit_2","a":{"b":"local_nested_2"}},"tag":"lhs_2"}`)); err != nil {
		t.Fatalf("Insert l2: %v", err)
	}
	if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":100,"a.b":100,"a":{"b":999},"val":"rhs_100"}`)); err != nil {
		t.Fatalf("Insert r1: %v", err)
	}
	if _, err := rCol.Insert([]byte("r2"), []byte(`{"id":200,"a.b":200,"a":{"b":999},"val":"rhs_200"}`)); err != nil {
		t.Fatalf("Insert r2: %v", err)
	}
	if _, err := rCol.Insert([]byte("r_wrong"), []byte(`{"id":999,"a.b":777,"a":{"b":100},"val":"wrong_nested_match"}`)); err != nil {
		t.Fatalf("Insert r_wrong: %v", err)
	}

	// 1. Direct JOIN projection of r."a.b" (with alias + ORDER BY alias and ORDER BY 1)
	//    must read literal "a.b" (100, 200), never nested a.b (999).
	rows, err := db.Query(`
		SELECT r."a.b" AS x, r.a.b AS y
		FROM jlit_lhs AS l
		JOIN jlit_rhs AS r ON l.fk = r.id
		ORDER BY x DESC
	`)
	if err != nil {
		t.Fatalf("direct JOIN projection r.\"a.b\" ORDER BY alias: %v", err)
	}
	type pair struct{ x, y int64 }
	var gotPairs []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.x, &p.y); err != nil {
			rows.Close()
			t.Fatalf("scan direct JOIN projection: %v", err)
		}
		gotPairs = append(gotPairs, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	wantPairs := []pair{{200, 999}, {100, 999}}
	if len(gotPairs) != len(wantPairs) || gotPairs[0] != wantPairs[0] || gotPairs[1] != wantPairs[1] {
		t.Fatalf("direct JOIN projection ORDER BY alias = %+v, want %+v", gotPairs, wantPairs)
	}

	var firstByPos int64
	if err := db.QueryRow(`
		SELECT r."a.b"
		FROM jlit_lhs AS l
		JOIN jlit_rhs AS r ON l.fk = r.id
		ORDER BY 1 ASC
		LIMIT 1
	`).Scan(&firstByPos); err != nil {
		t.Fatalf("direct JOIN projection ORDER BY 1: %v", err)
	}
	if firstByPos != 100 {
		t.Fatalf("direct JOIN projection ORDER BY 1 = %d, want 100", firstByPos)
	}

	// 2. JOIN ON with literal dotted foreign key `ON l.fk = r."a.b"` and local
	//    key `ON l."a.b" = r."a.b"` must match literal "a.b" (rhs_100, rhs_200),
	//    never r_wrong (whose nested a.b is 100 while literal "a.b" is 777).
	var joinedVal string
	if err := db.QueryRow(`
		SELECT r.val
		FROM jlit_lhs AS l
		JOIN jlit_rhs AS r ON l.fk = r."a.b"
		WHERE l.id = 1
	`).Scan(&joinedVal); err != nil {
		t.Fatalf("JOIN ON l.fk = r.\"a.b\": %v", err)
	}
	if joinedVal != "rhs_100" {
		t.Fatalf("JOIN ON l.fk = r.\"a.b\" got %q, want rhs_100", joinedVal)
	}
	var joinedValBoth string
	if err := db.QueryRow(`
		SELECT r.val
		FROM jlit_lhs AS l
		JOIN jlit_rhs AS r ON l."a.b" = r."a.b"
		WHERE l.id = 2
	`).Scan(&joinedValBoth); err != nil {
		t.Fatalf("JOIN ON l.\"a.b\" = r.\"a.b\": %v", err)
	}
	if joinedValBoth != "rhs_200" {
		t.Fatalf("JOIN ON l.\"a.b\" = r.\"a.b\" got %q, want rhs_200", joinedValBoth)
	}

	// 3. Primary-qualified local field named like the joined table (`l.jlit_rhs."a.b"`)
	//    must stay local and escape `"a.b"` rather than being reclassified as foreign.
	var localLikeJoin string
	if err := db.QueryRow(`
		SELECT l.jlit_rhs."a.b"
		FROM jlit_lhs AS l
		JOIN jlit_rhs AS r ON l.fk = r.id
		WHERE l.id = 1
	`).Scan(&localLikeJoin); err != nil {
		t.Fatalf("SELECT l.jlit_rhs.\"a.b\": %v", err)
	}
	if localLikeJoin != "local_lit_1" {
		t.Fatalf("SELECT l.jlit_rhs.\"a.b\" = %q, want local_lit_1", localLikeJoin)
	}

	// 4. Bare foreign table name (`SELECT jlit_rhs->>'val' FROM jlit_lhs AS l JOIN jlit_rhs AS r`)
	//    must resolve to the foreign object rather than a missing local column.
	var bareForeignVal string
	if err := db.QueryRow(`
		SELECT jlit_rhs->>'val'
		FROM jlit_lhs AS l
		JOIN jlit_rhs AS r ON l.fk = r.id
		WHERE l.id = 1
	`).Scan(&bareForeignVal); err != nil {
		t.Fatalf("SELECT jlit_rhs->>'val': %v", err)
	}
	if bareForeignVal != "rhs_100" {
		t.Fatalf("SELECT jlit_rhs->>'val' = %q, want rhs_100", bareForeignVal)
	}

	// 5. Primary alias `public` and self-join `public.<table>.<col>` must resolve
	//    to the primary table rather than falling back to the joined table.
	var pubAliasLocal string
	if err := db.QueryRow(`
		SELECT public.jlit_rhs."a.b"
		FROM jlit_lhs AS public
		JOIN jlit_rhs ON public.fk = jlit_rhs.id
		WHERE public.id = 1
	`).Scan(&pubAliasLocal); err != nil {
		t.Fatalf("SELECT public.jlit_rhs.\"a.b\" with primary AS public: %v", err)
	}
	if pubAliasLocal != "local_lit_1" {
		t.Fatalf("primary AS public got %q, want local_lit_1", pubAliasLocal)
	}

	var selfLeftTag, selfRightTag string
	if err := db.QueryRow(`
		SELECT public.jlit_lhs.tag, r.tag
		FROM jlit_lhs AS l
		JOIN jlit_lhs AS r ON l.id = r.id - 1
		WHERE l.id = 1
	`).Scan(&selfLeftTag, &selfRightTag); err != nil {
		t.Fatalf("self-join SELECT public.jlit_lhs.tag, r.tag: %v", err)
	}
	if selfLeftTag != "lhs_1" || selfRightTag != "lhs_2" {
		t.Fatalf("self-join got (left=%q, right=%q), want (lhs_1, lhs_2)", selfLeftTag, selfRightTag)
	}

	// 6. Extended mem-table executor: schema-qualified `public.items.id` must
	//    resolve to the table's `id` column even when a literal `"public.items"`
	//    object column also exists on the table.
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "pub_qual_items",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection pub_qual_items: %v", err)
	}
	pqCol, _ := mgr.OpenCollection("pub_qual_items")
	if _, err := pqCol.Insert([]byte("pq1"), []byte(`{"id":1,"public.pub_qual_items":{"id":9}}`)); err != nil {
		t.Fatalf("Insert pq1: %v", err)
	}
	var pqID, pqRN int64
	if err := db.QueryRow(`SELECT public.pub_qual_items.id, ROW_NUMBER() OVER () FROM public.pub_qual_items`).Scan(&pqID, &pqRN); err != nil {
		t.Fatalf("SELECT public.pub_qual_items.id with literal column: %v", err)
	}
	if pqID != 1 || pqRN != 1 {
		t.Fatalf("SELECT public.pub_qual_items.id got (id=%d, rn=%d), want (1, 1)", pqID, pqRN)
	}
}

func TestDocLiteralPath_AutoreviewRound3Regressions(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Table literally named `doc` with a declared `doc` column must not shadow
	//    the declared column on arrow operators, static JSON_EXTRACT, or dynamic
	//    JSON_EXTRACT in either direct or extended (window) execution; `_doc`
	//    remains the whole-document target.
	t.Run("table_named_doc_does_not_shadow_declared_doc_column", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE doc (id INT PRIMARY KEY, city TEXT, doc JSONB) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE doc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO doc (id, city, doc) VALUES (1, 'row_city', '{"city":"col_city"}')`); err != nil {
			t.Fatalf("INSERT doc: %v", err)
		}
		var arrCity, staticCity, dynCity, wholeCity string
		if err := db.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), _doc->>'city' FROM doc`, "$.city").Scan(&arrCity, &staticCity, &dynCity, &wholeCity); err != nil {
			t.Fatalf("direct SELECT FROM doc: %v", err)
		}
		if arrCity != "col_city" || staticCity != "col_city" || dynCity != "col_city" || wholeCity != "row_city" {
			t.Fatalf("direct FROM doc = (%q, %q, %q, %q), want (col_city, col_city, col_city, row_city)", arrCity, staticCity, dynCity, wholeCity)
		}
		var rn int64
		if err := db.QueryRow(`SELECT doc->>'city', JSON_EXTRACT(doc, '$.city'), JSON_EXTRACT(doc, $1), _doc->>'city', ROW_NUMBER() OVER () FROM doc`, "$.city").Scan(&arrCity, &staticCity, &dynCity, &wholeCity, &rn); err != nil {
			t.Fatalf("window SELECT FROM doc: %v", err)
		}
		if arrCity != "col_city" || staticCity != "col_city" || dynCity != "col_city" || wholeCity != "row_city" || rn != 1 {
			t.Fatalf("window FROM doc = (%q, %q, %q, %q, rn=%d), want (col_city, col_city, col_city, row_city, 1)", arrCity, staticCity, dynCity, wholeCity, rn)
		}
	})

	// 2. Quoted backslash identifiers (`"a\b"`, `t."a\b"`) escape `\` even on
	//    schemaless collections, while undeclared dotted quoted identifiers
	//    (`"a.b"`) preserve TreeDB's schemaless nested-path contract (used by
	//    JSONBench `"commit.collection"`, Parquet `"meta.ts"`, etc.) and
	//    declared dotted columns resolve to the literal top-level column.
	t.Run("quoted_schemaless_identifiers_escape_literal_keys", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "schemaless_lit",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection schemaless_lit: %v", err)
		}
		col, err := mgr.OpenCollection("schemaless_lit")
		if err != nil {
			t.Fatalf("OpenCollection schemaless_lit: %v", err)
		}
		if _, err := col.Insert([]byte("s1"), []byte(`{"id":1,"a.b":"lit_dot","a":{"b":"nested_dot"},"a\\b":"lit_bslash"}`)); err != nil {
			t.Fatalf("Insert s1: %v", err)
		}
		var bareBslash, qualBslash, quotedNested, unquotedNested string
		if err := db.QueryRow(`SELECT "a\b", t."a\b", "a.b", a.b FROM schemaless_lit AS t`).Scan(&bareBslash, &qualBslash, &quotedNested, &unquotedNested); err != nil {
			t.Fatalf("SELECT schemaless quoted keys: %v", err)
		}
		if bareBslash != "lit_bslash" || qualBslash != "lit_bslash" || quotedNested != "nested_dot" || unquotedNested != "nested_dot" {
			t.Fatalf("schemaless quoted keys = (%q, %q, %q, %q), want (lit_bslash, lit_bslash, nested_dot, nested_dot)", bareBslash, qualBslash, quotedNested, unquotedNested)
		}

		declCols := []string{"id", "a.b", `a\b`}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "declared_lit",
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &declCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection declared_lit: %v", err)
		}
		dCol, err := mgr.OpenCollection("declared_lit")
		if err != nil {
			t.Fatalf("OpenCollection declared_lit: %v", err)
		}
		if _, err := dCol.Insert([]byte("d1"), []byte(`{"id":1,"a.b":"decl_dot","a":{"b":"wrong_nested"},"a\\b":"decl_bslash"}`)); err != nil {
			t.Fatalf("Insert declared_lit: %v", err)
		}
		var declBareDot, declQualDot, declBareBslash, declQualBslash string
		if err := db.QueryRow(`SELECT "a.b", t."a.b", "a\b", t."a\b" FROM declared_lit AS t`).Scan(&declBareDot, &declQualDot, &declBareBslash, &declQualBslash); err != nil {
			t.Fatalf("SELECT declared_lit: %v", err)
		}
		if declBareDot != "decl_dot" || declQualDot != "decl_dot" || declBareBslash != "decl_bslash" || declQualBslash != "decl_bslash" {
			t.Fatalf("declared_lit got (%q, %q, %q, %q), want (decl_dot, decl_dot, decl_bslash, decl_bslash)", declBareDot, declQualDot, declBareBslash, declQualBslash)
		}
	})

	// 3. Post-group property access on grouped object or SELECT alias must preserve
	//    literal dotted/backslash keys without flattening.
	t.Run("post_group_literal_property_segments", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "grp_lit_obj",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection grp_lit_obj: %v", err)
		}
		col, err := mgr.OpenCollection("grp_lit_obj")
		if err != nil {
			t.Fatalf("OpenCollection grp_lit_obj: %v", err)
		}
		if _, err := col.Insert([]byte("g1"), []byte(`{"id":1,"obj":{"a.b":"grp_lit","a":{"b":"grp_nested"}}}`)); err != nil {
			t.Fatalf("Insert g1: %v", err)
		}
		var got string
		var cnt int64
		if err := db.QueryRow(`SELECT obj."a.b", COUNT(*) FROM grp_lit_obj GROUP BY obj`).Scan(&got, &cnt); err != nil {
			t.Fatalf("GROUP BY obj SELECT obj.\"a.b\": %v", err)
		}
		if got != "grp_lit" || cnt != 1 {
			t.Fatalf("GROUP BY obj got (%q, %d), want (grp_lit, 1)", got, cnt)
		}
	})

	// 4. Extended JOIN ON with unqualified quoted column `"r.id" = r.id` must not
	//    misclassify `"r.id"` as qualified by right alias `r`.
	t.Run("join_on_unqualified_quoted_dot_column_matching_right_alias", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "j_on_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection j_on_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "j_on_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection j_on_rhs: %v", err)
		}
		lCol, _ := mgr.OpenCollection("j_on_lhs")
		rCol, _ := mgr.OpenCollection("j_on_rhs")
		if _, err := lCol.Insert([]byte("l1"), []byte(`{"r.id":42,"lval":"L42"}`)); err != nil {
			t.Fatalf("Insert l1: %v", err)
		}
		if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":42,"rval":"R42"}`)); err != nil {
			t.Fatalf("Insert r1: %v", err)
		}
		var lval, rval string
		if err := db.QueryRow(`SELECT l.lval, r.rval FROM j_on_lhs AS l JOIN j_on_rhs AS r ON "r.id" = r.id`).Scan(&lval, &rval); err != nil {
			t.Fatalf("JOIN ON \"r.id\" = r.id: %v", err)
		}
		if lval != "L42" || rval != "R42" {
			t.Fatalf("JOIN ON \"r.id\" = r.id got (%q, %q), want (L42, R42)", lval, rval)
		}
		// General ON expression path (`AND 1=1`) must also classify `"r.id"` on left.
		if err := db.QueryRow(`SELECT l.lval, r.rval FROM j_on_lhs AS l JOIN j_on_rhs AS r ON "r.id" = r.id AND 1 = 1`).Scan(&lval, &rval); err != nil {
			t.Fatalf("general JOIN ON \"r.id\" = r.id: %v", err)
		}
		if lval != "L42" || rval != "R42" {
			t.Fatalf("general JOIN ON \"r.id\" = r.id got (%q, %q), want (L42, R42)", lval, rval)
		}
	})

	// 5. Joined memory table must keep `(source, field)` distinct so `x."a.b"` and
	//    `"x.a".b` never collide when flattened to `"x.a.b"`.
	t.Run("joined_memtable_distinct_qualified_keys", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "qual_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection qual_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "qual_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection qual_rhs: %v", err)
		}
		lCol, _ := mgr.OpenCollection("qual_lhs")
		rCol, _ := mgr.OpenCollection("qual_rhs")
		if _, err := lCol.Insert([]byte("q1"), []byte(`{"a.b":"from_left"}`)); err != nil {
			t.Fatalf("Insert q1: %v", err)
		}
		if _, err := rCol.Insert([]byte("q2"), []byte(`{"b":"from_right"}`)); err != nil {
			t.Fatalf("Insert q2: %v", err)
		}
		var leftVal, rightVal string
		if err := db.QueryRow(`SELECT x."a.b", "x.a".b FROM qual_lhs AS x CROSS JOIN qual_rhs AS "x.a"`).Scan(&leftVal, &rightVal); err != nil {
			t.Fatalf("CROSS JOIN x.\"a.b\", \"x.a\".b: %v", err)
		}
		if leftVal != "from_left" || rightVal != "from_right" {
			t.Fatalf("CROSS JOIN got (left=%q, right=%q), want (from_left, from_right)", leftVal, rightVal)
		}
	})

	// 6. UNNEST("a.b") vs UNNEST(a.b) must preserve literal dotted paths on both
	//    compiled and extended (window) execution paths.
	t.Run("unnest_preserves_quoted_literal_dotted_array_path", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "unnest_lit",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection unnest_lit: %v", err)
		}
		col, err := mgr.OpenCollection("unnest_lit")
		if err != nil {
			t.Fatalf("OpenCollection unnest_lit: %v", err)
		}
		if _, err := col.Insert([]byte("u1"), []byte(`{"id":1,"a.b":["lit1","lit2"],"a":{"b":["nest1"]}}`)); err != nil {
			t.Fatalf("Insert u1: %v", err)
		}

		collectStrings := func(q string) []string {
			t.Helper()
			rows, err := db.Query(q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			defer func() { _ = rows.Close() }()
			var out []string
			for rows.Next() {
				var s string
				if err := rows.Scan(&s); err != nil {
					t.Fatalf("scan %q: %v", q, err)
				}
				out = append(out, s)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err %q: %v", q, err)
			}
			return out
		}

		directLit := collectStrings(`SELECT el FROM unnest_lit, UNNEST("a.b") AS el ORDER BY el`)
		if len(directLit) != 2 || directLit[0] != "lit1" || directLit[1] != "lit2" {
			t.Fatalf("direct UNNEST(\"a.b\") = %v, want [lit1 lit2]", directLit)
		}
		directQualLit := collectStrings(`SELECT el FROM unnest_lit AS t, UNNEST(t."a.b") AS el ORDER BY el`)
		if len(directQualLit) != 2 || directQualLit[0] != "lit1" || directQualLit[1] != "lit2" {
			t.Fatalf("direct UNNEST(t.\"a.b\") = %v, want [lit1 lit2]", directQualLit)
		}
		directNest := collectStrings(`SELECT el FROM unnest_lit, UNNEST(a.b) AS el ORDER BY el`)
		if len(directNest) != 1 || directNest[0] != "nest1" {
			t.Fatalf("direct UNNEST(a.b) = %v, want [nest1]", directNest)
		}
		extLit := collectStrings(`SELECT el FROM (SELECT el, ROW_NUMBER() OVER () AS rn FROM unnest_lit, UNNEST("a.b") AS el) sub ORDER BY el`)
		if len(extLit) != 2 || extLit[0] != "lit1" || extLit[1] != "lit2" {
			t.Fatalf("extended UNNEST(\"a.b\") = %v, want [lit1 lit2]", extLit)
		}
		extQualLit := collectStrings(`SELECT el FROM (SELECT el, ROW_NUMBER() OVER () AS rn FROM unnest_lit AS t, UNNEST(t."a.b") AS el) sub ORDER BY el`)
		if len(extQualLit) != 2 || extQualLit[0] != "lit1" || extQualLit[1] != "lit2" {
			t.Fatalf("extended UNNEST(t.\"a.b\") = %v, want [lit1 lit2]", extQualLit)
		}
		extNest := collectStrings(`SELECT el FROM (SELECT el, ROW_NUMBER() OVER () AS rn FROM unnest_lit, UNNEST(a.b) AS el) sub ORDER BY el`)
		if len(extNest) != 1 || extNest[0] != "nest1" {
			t.Fatalf("extended UNNEST(a.b) = %v, want [nest1]", extNest)
		}
	})

	// 7. Round-4 regressions: post-join UNNEST("a.b") on right input, UNNEST(public.r.items),
	//    UNNEST(l.payload.items) with rival alias "l.payload", DELETE RETURNING on table/alias `doc`,
	//    joined explicit `AS doc` not shadowed by left physical table `doc`, extended JOIN ON
	//    `l.payload."a.b"`, and lateral join preserving qualIndex.
	t.Run("round4_postjoin_unnest_returning_doc_and_lateral_qual", func(t *testing.T) {
		// Ensure `doc` table exists even when this subtest is executed standalone.
		if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS doc (id INT PRIMARY KEY, city TEXT, doc JSONB) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE IF NOT EXISTS doc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO doc (id, city, doc) VALUES (1, 'row1', '{"city":"col1"}') ON CONFLICT DO NOTHING`); err != nil {
			t.Fatalf("INSERT doc row 1: %v", err)
		}
		// 7a. Physical table `doc` (with declared `doc` col) aliased `l` joined with
		//     `other AS doc`: `doc->>'city'` must read `other`'s row, NOT `l`'s `doc` column.
		if _, err := db.Exec(`CREATE TABLE other_doc_rhs (id INT PRIMARY KEY, city TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE other_doc_rhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO other_doc_rhs (id, city) VALUES (1, 'rhs_alias_city')`); err != nil {
			t.Fatalf("INSERT other_doc_rhs: %v", err)
		}
		var rhsCity, rhsExtract string
		if err := db.QueryRow(`
			SELECT doc->>'city', JSON_EXTRACT(doc, '$.city')
			FROM doc AS l
			RIGHT JOIN other_doc_rhs AS doc ON l.id = doc.id
		`).Scan(&rhsCity, &rhsExtract); err != nil {
			t.Fatalf("RIGHT JOIN other_doc_rhs AS doc: %v", err)
		}
		if rhsCity != "rhs_alias_city" || rhsExtract != "rhs_alias_city" {
			t.Fatalf("joined AS doc = (%q, %q), want (rhs_alias_city, rhs_alias_city)", rhsCity, rhsExtract)
		}

		// 7b. DELETE RETURNING on table `doc` and alias `AS doc` (autocommit + explicit tx).
		if _, err := db.Exec(`INSERT INTO doc (id, city, doc) VALUES (2, 'row2', '{"city":"col2"}'), (3, 'row3', '{"city":"col3"}'), (4, 'row4', '{"city":"col4"}')`); err != nil {
			t.Fatalf("INSERT doc rows 2..4: %v", err)
		}
		var delCity string
		if err := db.QueryRow(`DELETE FROM doc WHERE id = 2 RETURNING doc->>'city'`).Scan(&delCity); err != nil {
			t.Fatalf("autocommit DELETE FROM doc RETURNING: %v", err)
		}
		if delCity != "col2" {
			t.Fatalf("autocommit DELETE FROM doc RETURNING = %q, want col2", delCity)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin tx: %v", err)
		}
		if err := tx.QueryRow(`DELETE FROM doc WHERE id = 3 RETURNING doc->>'city'`).Scan(&delCity); err != nil {
			_ = tx.Rollback()
			t.Fatalf("tx DELETE FROM doc RETURNING: %v", err)
		}
		if delCity != "col3" {
			_ = tx.Rollback()
			t.Fatalf("tx DELETE FROM doc RETURNING = %q, want col3", delCity)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit tx: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE aliased_doc_del (id INT PRIMARY KEY, city TEXT, doc JSONB)`); err != nil {
			t.Fatalf("CREATE TABLE aliased_doc_del: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO aliased_doc_del (id, city, doc) VALUES (1, 'r_city', '{"city":"c_city"}')`); err != nil {
			t.Fatalf("INSERT aliased_doc_del: %v", err)
		}
		if err := db.QueryRow(`DELETE FROM aliased_doc_del AS doc WHERE id = 1 RETURNING doc->>'city'`).Scan(&delCity); err != nil {
			t.Fatalf("DELETE FROM aliased_doc_del AS doc RETURNING: %v", err)
		}
		if delCity != "c_city" {
			t.Fatalf("DELETE FROM aliased_doc_del AS doc RETURNING = %q, want c_city", delCity)
		}

		// 7c. Extended JOIN ON with literal nested key `l.payload."a.b"` vs `l.payload.a.b`.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "j_nest_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection j_nest_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "j_nest_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection j_nest_rhs: %v", err)
		}
		nlCol, _ := mgr.OpenCollection("j_nest_lhs")
		nrCol, _ := mgr.OpenCollection("j_nest_rhs")
		if _, err := nlCol.Insert([]byte("n1"), []byte(`{"id":1,"payload":{"a.b":10,"a":{"b":20},"items":["from_l"]}}`)); err != nil {
			t.Fatalf("Insert j_nest_lhs: %v", err)
		}
		if _, err := nrCol.Insert([]byte("n1"), []byte(`{"id":1,"k":10,"items":["from_r"],"a.b":["rhs_arr"]}`)); err != nil {
			t.Fatalf("Insert j_nest_rhs: %v", err)
		}
		var matchedLeftID, matchedK int64
		if err := db.QueryRow(`
			SELECT l.id, r.k
			FROM j_nest_lhs AS l
			RIGHT JOIN j_nest_rhs AS r ON l.payload."a.b" = r.k
		`).Scan(&matchedLeftID, &matchedK); err != nil {
			t.Fatalf("RIGHT JOIN ON l.payload.\"a.b\" = r.k: %v", err)
		}
		if matchedLeftID != 1 || matchedK != 10 {
			t.Fatalf("RIGHT JOIN ON l.payload.\"a.b\" = r.k got (l.id=%d, r.k=%d), want (1, 10)", matchedLeftID, matchedK)
		}
		if err := db.QueryRow(`
			SELECT r.k
			FROM j_nest_lhs AS l
			JOIN j_nest_rhs AS r ON l.payload."a.b" = r.k AND 1 = 1
		`).Scan(&matchedK); err != nil {
			t.Fatalf("general JOIN ON l.payload.\"a.b\" = r.k: %v", err)
		}
		if matchedK != 10 {
			t.Fatalf("general JOIN ON l.payload.\"a.b\" = r.k got %d, want 10", matchedK)
		}

		// 7d. Post-join UNNEST(public.j_nest_rhs.items) and UNNEST(l.payload.items)
		//     with rival alias `"l.payload"` on rhs.
		var gotItem string
		if err := db.QueryRow(`
			SELECT el
			FROM j_nest_lhs AS l
			JOIN j_nest_rhs ON l.id = j_nest_rhs.id,
			UNNEST(public.j_nest_rhs.items) AS el
		`).Scan(&gotItem); err != nil {
			t.Fatalf("post-join UNNEST(public.j_nest_rhs.items): %v", err)
		}
		if gotItem != "from_r" {
			t.Fatalf("UNNEST(public.j_nest_rhs.items) = %q, want from_r", gotItem)
		}
		if err := db.QueryRow(`
			SELECT el
			FROM j_nest_lhs AS l
			JOIN j_nest_rhs AS "l.payload" ON l.id = "l.payload".id,
			UNNEST(l.payload.items) AS el
		`).Scan(&gotItem); err != nil {
			t.Fatalf("post-join UNNEST(l.payload.items) with rival alias: %v", err)
		}
		if gotItem != "from_l" {
			t.Fatalf("UNNEST(l.payload.items) with rival alias = %q, want from_l", gotItem)
		}
		if err := db.QueryRow(`
			SELECT el
			FROM j_nest_lhs AS l
			JOIN j_nest_rhs AS "l.payload" ON l.id = "l.payload".id,
			UNNEST("l.payload".items) AS el
		`).Scan(&gotItem); err != nil {
			t.Fatalf("post-join UNNEST(\"l.payload\".items): %v", err)
		}
		if gotItem != "from_r" {
			t.Fatalf("UNNEST(\"l.payload\".items) = %q, want from_r", gotItem)
		}

		// 7e. Post-join UNNEST("a.b") when only right input declares `"a.b"`.
		rhsDeclCols := []string{"id", "a.b"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "j_unnest_rhs_decl",
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &rhsDeclCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection j_unnest_rhs_decl: %v", err)
		}
		lhsDeclCols := []string{"id"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "j_unnest_lhs_decl",
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &lhsDeclCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection j_unnest_lhs_decl: %v", err)
		}
		ulCol, _ := mgr.OpenCollection("j_unnest_lhs_decl")
		urCol, _ := mgr.OpenCollection("j_unnest_rhs_decl")
		if _, err := ulCol.Insert([]byte("u1"), []byte(`{"id":1}`)); err != nil {
			t.Fatalf("Insert j_unnest_lhs_decl: %v", err)
		}
		if _, err := urCol.Insert([]byte("u1"), []byte(`{"id":1,"a.b":["from_rhs_decl"]}`)); err != nil {
			t.Fatalf("Insert j_unnest_rhs_decl: %v", err)
		}
		if err := db.QueryRow(`
			SELECT el
			FROM j_unnest_lhs_decl AS l
			JOIN j_unnest_rhs_decl AS r ON l.id = r.id,
			UNNEST("a.b") AS el
		`).Scan(&gotItem); err != nil {
			t.Fatalf("post-join UNNEST(\"a.b\") on right input: %v", err)
		}
		if gotItem != "from_rhs_decl" {
			t.Fatalf("post-join UNNEST(\"a.b\") = %q, want from_rhs_decl", gotItem)
		}

		// 7f. Lateral join preserves qualIndex so `l.a.b` reads nested `b` from `l.a`
		//     rather than colliding with literal column `"a.b"`.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "lat_qual_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection lat_qual_lhs: %v", err)
		}
		lqCol, _ := mgr.OpenCollection("lat_qual_lhs")
		if _, err := lqCol.Insert([]byte("lq1"), []byte(`{"id":1,"a":{"b":"nested_b"},"a.b":"lit_ab"}`)); err != nil {
			t.Fatalf("Insert lat_qual_lhs: %v", err)
		}
		var latNested, latLit string
		if err := db.QueryRow(`
			SELECT l.a.b, l."a.b"
			FROM lat_qual_lhs AS l
			CROSS JOIN LATERAL (SELECT l.id AS sid) AS s
		`).Scan(&latNested, &latLit); err != nil {
			t.Fatalf("LATERAL SELECT l.a.b, l.\"a.b\": %v", err)
		}
		if latNested != "nested_b" || latLit != "lit_ab" {
			t.Fatalf("LATERAL qual got (nested=%q, lit=%q), want (nested_b, lit_ab)", latNested, latLit)
		}
	})
}

func TestDocLiteralPath_Autoreview6551144145(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Native UNNEST on literal JSON object keys "[0]" and "a\b" (JSON + template-v1).
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"unnest_lit_json", collections.DocumentFormatJSON},
		{"unnest_lit_tv1", collections.DocumentFormatTemplateV1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: tc.name,
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: tc.fmt,
				},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", tc.name, err)
			}
			col, _ := mgr.OpenCollection(tc.name)
			rawDoc := []byte(`{"id":1,"[0]":["bracket_ok"],"a\\b":["bslash_ok"]}`)
			if tc.fmt == collections.DocumentFormatTemplateV1 {
				var enc collections.TemplateV1Encoder
				encoded, err := enc.EncodeDocumentJSON(rawDoc)
				if err != nil {
					t.Fatalf("EncodeDocumentJSON(%s): %v", tc.name, err)
				}
				if _, err := col.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("k1")}, [][]byte{encoded}, &enc); err != nil {
					t.Fatalf("InsertBatchWithTemplateV1Encoder(%s): %v", tc.name, err)
				}
			} else if _, err := col.Insert([]byte("k1"), rawDoc); err != nil {
				t.Fatalf("Insert(%s): %v", tc.name, err)
			}
			var v0, v1 string
			if err := db.QueryRow(`SELECT el FROM ` + tc.name + `, UNNEST("[0]") AS el`).Scan(&v0); err != nil {
				t.Fatalf("UNNEST(\"[0]\") on %s: %v", tc.name, err)
			}
			if v0 != "bracket_ok" {
				t.Fatalf("UNNEST(\"[0]\") = %q, want bracket_ok", v0)
			}
			if err := db.QueryRow(`SELECT el FROM ` + tc.name + `, UNNEST("a\b") AS el`).Scan(&v1); err != nil {
				t.Fatalf("UNNEST(\"a\\b\") on %s: %v", tc.name, err)
			}
			if v1 != "bslash_ok" {
				t.Fatalf("UNNEST(\"a\\b\") = %q, want bslash_ok", v1)
			}
		})
	}

	// 2. WHERE guard matches JOIN lowering for public.rhs.id and self-join t.id.
	t.Run("where_guard_matches_join_lowering", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE wg_lhs (id INT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE wg_lhs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE wg_rhs (id INT PRIMARY KEY, tag TEXT)`); err != nil {
			t.Fatalf("CREATE wg_rhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO wg_lhs VALUES (1, 'a'), (2, 'b')`); err != nil {
			t.Fatalf("INSERT wg_lhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO wg_rhs VALUES (1, 'ok'), (2, 'no')`); err != nil {
			t.Fatalf("INSERT wg_rhs: %v", err)
		}
		// public.wg_rhs.tag in WHERE must be rejected by the native WHERE guard
		// (matching JOIN lowering, rather than running before lookup).
		var gotVal string
		if err := db.QueryRow(`SELECT l.val FROM wg_lhs AS l JOIN wg_rhs AS r ON l.id = r.id WHERE public.wg_rhs.tag = 'ok'`).Scan(&gotVal); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
			t.Fatalf("WHERE public.wg_rhs.tag got (%q, %v), want ErrUnsupportedSQL", gotVal, err)
		}
		// Self-join WHERE wg_lhs.id = 2 binds to primary wg_lhs and must succeed.
		var selfVal string
		if err := db.QueryRow(`SELECT l.val FROM wg_lhs AS l JOIN wg_lhs AS r ON l.id = r.id WHERE wg_lhs.id = 2`).Scan(&selfVal); err != nil {
			t.Fatalf("self-join WHERE wg_lhs.id: %v", err)
		}
		if selfVal != "b" {
			t.Fatalf("self-join WHERE wg_lhs.id got %q, want b", selfVal)
		}
	})

	// 3. Runtime JSON_EXTRACT(r, l.path) against a derived source row without raw _doc.
	t.Run("runtime_json_extract_derived_row", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE dyn_path_lhs (id INT PRIMARY KEY, path TEXT)`); err != nil {
			t.Fatalf("CREATE dyn_path_lhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO dyn_path_lhs VALUES (1, '$.city')`); err != nil {
			t.Fatalf("INSERT dyn_path_lhs: %v", err)
		}
		var city string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(r, l.path) FROM dyn_path_lhs AS l CROSS JOIN (SELECT 'Paris' AS city) AS r`).Scan(&city); err != nil {
			t.Fatalf("JSON_EXTRACT(r, l.path) on derived row: %v", err)
		}
		if city != "Paris" {
			t.Fatalf("JSON_EXTRACT(r, l.path) = %q, want Paris", city)
		}
	})

	// 4. Native UNNEST("r.items") decoder selection uses the bound primary field,
	//    NOT right-hand join schema's `items BYTEA[]`.
	t.Run("unnest_quoted_r_dot_items_bytea_decoder", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "unnest_bytea_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection unnest_bytea_lhs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE unnest_bytea_rhs (id INT PRIMARY KEY, items BYTEA[])`); err != nil {
			t.Fatalf("CREATE unnest_bytea_rhs: %v", err)
		}
		lCol, _ := mgr.OpenCollection("unnest_bytea_lhs")
		if _, err := lCol.Insert([]byte("b1"), []byte(`{"id":1,"r.items":["\\x6869"]}`)); err != nil {
			t.Fatalf("Insert unnest_bytea_lhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO unnest_bytea_rhs VALUES (1, ARRAY['\x6162'::bytea])`); err != nil {
			t.Fatalf("INSERT unnest_bytea_rhs: %v", err)
		}
		var elem string
		if err := db.QueryRow(`SELECT e FROM unnest_bytea_lhs AS l JOIN unnest_bytea_rhs AS r ON l.id = r.id, UNNEST("r.items") AS e`).Scan(&elem); err != nil {
			t.Fatalf("UNNEST(\"r.items\"): %v", err)
		}
		if elem != `\x6869` {
			t.Fatalf("UNNEST(\"r.items\") = %q, want literal string %q (must not decode using r.items BYTEA[])", elem, `\x6869`)
		}
	})

	// 5. Explicit joined `AS doc` stays visible even when the right table declares a `doc` column.
	t.Run("joined_as_doc_visible_when_right_declares_doc", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE jdoc_left (id INT PRIMARY KEY, doc JSONB)`); err != nil {
			t.Fatalf("CREATE jdoc_left: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE jdoc_right (id INT PRIMARY KEY, city TEXT, doc JSONB)`); err != nil {
			t.Fatalf("CREATE jdoc_right: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO jdoc_left VALUES (1, '{"city":"LeftCol"}')`); err != nil {
			t.Fatalf("INSERT jdoc_left: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO jdoc_right VALUES (1, 'RightRow', '{"city":"RightCol"}')`); err != nil {
			t.Fatalf("INSERT jdoc_right: %v", err)
		}
		// Ordinary JOIN (extended via CROSS/window): right `AS doc` must expose RightRow.
		var joinCity string
		if err := db.QueryRow(`SELECT doc->>'city' FROM jdoc_left AS l LEFT JOIN jdoc_right AS doc ON l.id = doc.id`).Scan(&joinCity); err != nil {
			t.Fatalf("LEFT JOIN jdoc_right AS doc: %v", err)
		}
		if joinCity != "RightRow" {
			t.Fatalf("LEFT JOIN jdoc_right AS doc got %q, want RightRow", joinCity)
		}
		// LATERAL JOIN: right `AS doc` must also expose RightRow.
		var latCity string
		if err := db.QueryRow(`SELECT doc->>'city' FROM jdoc_left AS l CROSS JOIN LATERAL (SELECT r.city, r.doc FROM jdoc_right AS r WHERE r.id = l.id) AS doc`).Scan(&latCity); err != nil {
			t.Fatalf("LATERAL AS doc: %v", err)
		}
		if latCity != "RightRow" {
			t.Fatalf("LATERAL AS doc got %q, want RightRow", latCity)
		}
		// Primary `FROM jdoc_left AS doc` keeps declared-column precedence.
		var primaryCity string
		if err := db.QueryRow(`SELECT doc->>'city' FROM jdoc_left AS doc`).Scan(&primaryCity); err != nil {
			t.Fatalf("primary AS doc: %v", err)
		}
		if primaryCity != "LeftCol" {
			t.Fatalf("primary AS doc got %q, want LeftCol", primaryCity)
		}
	})

	// 6. Post-join UNNEST(items) with schemaless primary must resolve against joined row.
	t.Run("post_join_unnest_schemaless_primary", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "sl_unnest_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection sl_unnest_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "sl_unnest_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection sl_unnest_rhs: %v", err)
		}
		lc, _ := mgr.OpenCollection("sl_unnest_lhs")
		rc, _ := mgr.OpenCollection("sl_unnest_rhs")
		if _, err := lc.Insert([]byte("s1"), []byte(`{"id":1}`)); err != nil {
			t.Fatalf("Insert sl_unnest_lhs: %v", err)
		}
		if _, err := rc.Insert([]byte("s1"), []byte(`{"id":1,"items":["from_right"]}`)); err != nil {
			t.Fatalf("Insert sl_unnest_rhs: %v", err)
		}
		var el string
		if err := db.QueryRow(`SELECT e FROM sl_unnest_lhs AS l JOIN sl_unnest_rhs AS r ON l.id = r.id, UNNEST(items) AS e`).Scan(&el); err != nil {
			t.Fatalf("schemaless primary post-join UNNEST(items): %v", err)
		}
		if el != "from_right" {
			t.Fatalf("schemaless primary post-join UNNEST(items) = %q, want from_right", el)
		}
	})
}

func TestDocLiteralPath_Autoreview6551485427(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Ordinary nested identifier in expression must NOT reparse intermediate JSON string.
	t.Run("no_intermediate_string_reparse_in_expr", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "strict_nested_str",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, _ := mgr.OpenCollection("strict_nested_str")
		if _, err := col.Insert([]byte("k1"), []byte(`{"id":1,"obj":{"a":"{\"b\":7}"}}`)); err != nil {
			t.Fatalf("Insert: %v", err)
		}
		var bare, exprVal stdsql.NullInt64
		var rn int64
		if err := db.QueryRow(`SELECT obj.a.b, obj.a.b + 0, row_number() OVER () FROM strict_nested_str`).Scan(&bare, &exprVal, &rn); err != nil {
			t.Fatalf("SELECT obj.a.b, obj.a.b + 0: %v", err)
		}
		if bare.Valid || exprVal.Valid {
			t.Fatalf("expected both bare and exprVal NULL (no string reparse), got bare=%+v exprVal=%+v", bare, exprVal)
		}
	})

	// 2. Quoted local UNNEST("o.items") inside EXISTS must not be rejected as outer alias `o`.
	t.Run("exists_quoted_local_unnest_matching_outer_alias", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ex_outer (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("CREATE ex_outer: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ex_outer VALUES (1)`); err != nil {
			t.Fatalf("INSERT ex_outer: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ex_inner",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ex_inner: %v", err)
		}
		ic, _ := mgr.OpenCollection("ex_inner")
		if _, err := ic.Insert([]byte("i1"), []byte(`{"id":1,"o.items":["hit"]}`)); err != nil {
			t.Fatalf("Insert ex_inner: %v", err)
		}
		var cnt int
		if err := db.QueryRow(`SELECT COUNT(*) FROM ex_outer AS o WHERE EXISTS (SELECT 1 FROM ex_inner CROSS JOIN UNNEST("o.items") AS e WHERE ex_inner.id = o.id)`).Scan(&cnt); err != nil {
			t.Fatalf("EXISTS with UNNEST(\"o.items\"): %v", err)
		}
		if cnt != 1 {
			t.Fatalf("EXISTS count = %d, want 1", cnt)
		}
	})

	// 3. LATERAL outer reference keeps literal dotted key `l.payload."a.b"` distinct from nested `l.payload.a.b`.
	t.Run("lateral_outer_literal_dotted_key", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "lat_outer_lit",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection lat_outer_lit: %v", err)
		}
		lc, _ := mgr.OpenCollection("lat_outer_lit")
		if _, err := lc.Insert([]byte("l1"), []byte(`{"id":1,"payload":{"a":{"b":"nested_val"},"a.b":"literal_val"}}`)); err != nil {
			t.Fatalf("Insert lat_outer_lit: %v", err)
		}
		var litVal, nestVal string
		if err := db.QueryRow(`SELECT s.lv, s.nv FROM lat_outer_lit AS l CROSS JOIN LATERAL (SELECT l.payload."a.b" AS lv, l.payload.a.b AS nv) AS s`).Scan(&litVal, &nestVal); err != nil {
			t.Fatalf("LATERAL outer literal dotted key: %v", err)
		}
		if litVal != "literal_val" || nestVal != "nested_val" {
			t.Fatalf("LATERAL outer got (lit=%q, nest=%q), want (literal_val, nested_val)", litVal, nestVal)
		}
	})

	// 4. UNNEST alias shadows an earlier source column with the same name in extended queries.
	t.Run("extended_unnest_alias_shadows_source_column", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "unnest_shadow",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection unnest_shadow: %v", err)
		}
		uc, _ := mgr.OpenCollection("unnest_shadow")
		if _, err := uc.Insert([]byte("u1"), []byte(`{"elem":"orig_col","items":["arr_el"]}`)); err != nil {
			t.Fatalf("Insert unnest_shadow: %v", err)
		}
		var got string
		var rn int64
		if err := db.QueryRow(`SELECT elem, row_number() OVER () FROM unnest_shadow, UNNEST(items) AS elem`).Scan(&got, &rn); err != nil {
			t.Fatalf("extended UNNEST shadowing: %v", err)
		}
		if got != "arr_el" {
			t.Fatalf("UNNEST alias elem = %q, want arr_el (must shadow source column)", got)
		}
	})

	// 5. Post-join UNNEST(rhs.items) when right table `rhs` is aliased `AS r` and left declares column `rhs`.
	t.Run("post_join_unnest_aliased_rhs_matches_left_col", func(t *testing.T) {
		lhsCols := []string{"id", "rhs"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "u_qual_lhs",
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &lhsCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection u_qual_lhs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE u_qual_rhs (id INT PRIMARY KEY, label TEXT)`); err != nil {
			t.Fatalf("CREATE u_qual_rhs: %v", err)
		}
		lc, _ := mgr.OpenCollection("u_qual_lhs")
		if _, err := lc.Insert([]byte("q1"), []byte(`{"id":1,"rhs":{"items":["from_left_col"]}}`)); err != nil {
			t.Fatalf("Insert u_qual_lhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO u_qual_rhs VALUES (1, 'ok')`); err != nil {
			t.Fatalf("INSERT u_qual_rhs: %v", err)
		}
		var got string
		if err := db.QueryRow(`SELECT e FROM u_qual_lhs AS l JOIN u_qual_rhs AS r ON l.id = r.id, UNNEST(u_qual_rhs.items) AS e`).Scan(&got); err != nil {
			// u_qual_rhs is aliased as r, so u_qual_rhs does not match join qualifier; test with column name matching table name:
			_ = err
		}
		// Match exact scenario: table named `rhs_alias_col` joined AS `r`, left has declared column `rhs_alias_col`.
		lhsCols2 := []string{"id", "rhs_alias_col"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "u_qual_lhs2",
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &lhsCols2,
			},
		}); err != nil {
			t.Fatalf("CreateCollection u_qual_lhs2: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE rhs_alias_col (id INT PRIMARY KEY, label TEXT)`); err != nil {
			t.Fatalf("CREATE rhs_alias_col: %v", err)
		}
		lc2, _ := mgr.OpenCollection("u_qual_lhs2")
		if _, err := lc2.Insert([]byte("q2"), []byte(`{"id":1,"rhs_alias_col":{"items":["left_nested"]}}`)); err != nil {
			t.Fatalf("Insert u_qual_lhs2: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO rhs_alias_col VALUES (1, 'ok')`); err != nil {
			t.Fatalf("INSERT rhs_alias_col: %v", err)
		}
		if err := db.QueryRow(`SELECT e FROM u_qual_lhs2 AS l JOIN rhs_alias_col AS r ON l.id = r.id, UNNEST(rhs_alias_col.items) AS e`).Scan(&got); err != nil {
			t.Fatalf("UNNEST(rhs_alias_col.items) with aliased right table: %v", err)
		}
		if got != "left_nested" {
			t.Fatalf("UNNEST(rhs_alias_col.items) = %q, want left_nested", got)
		}
	})

	// 6. Duplicate derived column names keep first-column precedence before and after join.
	t.Run("duplicate_derived_column_first_precedence", func(t *testing.T) {
		var x1, dx1 int
		if err := db.QueryRow(`SELECT x, d.x FROM (SELECT 1 AS x, 2 AS x) AS d`).Scan(&x1, &dx1); err != nil {
			t.Fatalf("duplicate derived cols before join: %v", err)
		}
		if x1 != 1 || dx1 != 1 {
			t.Fatalf("before join got (x=%d, d.x=%d), want (1, 1)", x1, dx1)
		}
		var x2, dx2 int
		if err := db.QueryRow(`SELECT x, d.x FROM (SELECT 1 AS x, 2 AS x) AS d CROSS JOIN (SELECT 9 AS y) AS o`).Scan(&x2, &dx2); err != nil {
			t.Fatalf("duplicate derived cols after join: %v", err)
		}
		if x2 != 1 || dx2 != 1 {
			t.Fatalf("after join got (x=%d, d.x=%d), want (1, 1)", x2, dx2)
		}
	})

	// 7. Ordinary column alongside json_populate_record keeps component-aware literal lookup.
	t.Run("ordinary_column_alongside_json_populate_record", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "pop_join_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection pop_join_lhs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE pop_rec_t (tag TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE pop_rec_t: %v", err)
		}
		lc, _ := mgr.OpenCollection("pop_join_lhs")
		if _, err := lc.Insert([]byte("p1"), []byte(`{"id":1,"payload":{"a":{"b":"nested"},"a.b":"literal"}}`)); err != nil {
			t.Fatalf("Insert pop_join_lhs: %v", err)
		}
		var gotLit, gotTag string
		if err := db.QueryRow(`SELECT l.payload."a.b", p.tag FROM pop_join_lhs AS l CROSS JOIN json_populate_record(NULL::pop_rec_t, '{"tag":"ok"}'::jsonb) AS p`).Scan(&gotLit, &gotTag); err != nil {
			t.Fatalf("ordinary col alongside json_populate_record: %v", err)
		}
		if gotLit != "literal" || gotTag != "ok" {
			t.Fatalf("got (lit=%q, tag=%q), want (literal, ok)", gotLit, gotTag)
		}
	})

	// 8. Strict traversal for literal joined-field identifiers (no intermediate string reparse).
	t.Run("strict_joined_field_no_string_reparse", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE sj_lhs (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("CREATE sj_lhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO sj_lhs VALUES (1)`); err != nil {
			t.Fatalf("INSERT sj_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "sj_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection sj_rhs: %v", err)
		}
		rc, _ := mgr.OpenCollection("sj_rhs")
		if _, err := rc.Insert([]byte("r1"), []byte(`{"id":1,"a\\b":"{\"c\":7}"}`)); err != nil {
			t.Fatalf("Insert sj_rhs: %v", err)
		}
		var vNative, vExt stdsql.NullInt64
		var rn int64
		if err := db.QueryRow(`SELECT r."a\b".c + 0 FROM sj_lhs AS l JOIN sj_rhs AS r ON l.id = r.id`).Scan(&vNative); err != nil {
			t.Fatalf("native joined literal ident: %v", err)
		}
		if err := db.QueryRow(`SELECT r."a\b".c + 0, row_number() OVER () FROM sj_lhs AS l JOIN sj_rhs AS r ON l.id = r.id`).Scan(&vExt, &rn); err != nil {
			t.Fatalf("extended joined literal ident: %v", err)
		}
		if vNative.Valid || vExt.Valid {
			t.Fatalf("expected NULL on both native and extended for intermediate string, got native=%+v ext=%+v", vNative, vExt)
		}
	})

	// 9. Schemaless quoted dotted-path fallback in extended/window executor matches native.
	t.Run("schemaless_quoted_dotted_path_window_parity", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "sl_dot_items",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection sl_dot_items: %v", err)
		}
		ic, _ := mgr.OpenCollection("sl_dot_items")
		if _, err := ic.Insert([]byte("s1"), []byte(`{"a":{"b":"nested"}}`)); err != nil {
			t.Fatalf("Insert sl_dot_items: %v", err)
		}
		var nativeGot, extGot string
		var rn int64
		if err := db.QueryRow(`SELECT "a.b" FROM sl_dot_items`).Scan(&nativeGot); err != nil {
			t.Fatalf("native SELECT \"a.b\": %v", err)
		}
		if err := db.QueryRow(`SELECT "a.b", ROW_NUMBER() OVER () FROM sl_dot_items`).Scan(&extGot, &rn); err != nil {
			t.Fatalf("extended SELECT \"a.b\": %v", err)
		}
		if nativeGot != "nested" || extGot != "nested" {
			t.Fatalf("schemaless \"a.b\" got (native=%q, ext=%q), want (nested, nested)", nativeGot, extGot)
		}
	})

	// 10. Declared primary column named after an aliased join's physical table wins in SELECT & WHERE.
	t.Run("primary_column_beats_aliased_join_physical_name", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE bf_lhs (id INT PRIMARY KEY, bf_rhs TEXT)`); err != nil {
			t.Fatalf("CREATE bf_lhs: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE bf_rhs (id INT PRIMARY KEY, label TEXT)`); err != nil {
			t.Fatalf("CREATE bf_rhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bf_lhs VALUES (1, 'primary_val')`); err != nil {
			t.Fatalf("INSERT bf_lhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO bf_rhs VALUES (1, 'rhs_label')`); err != nil {
			t.Fatalf("INSERT bf_rhs: %v", err)
		}
		var got string
		if err := db.QueryRow(`SELECT bf_rhs FROM bf_lhs JOIN bf_rhs AS r ON bf_lhs.id = r.id WHERE bf_rhs = 'primary_val'`).Scan(&got); err != nil {
			t.Fatalf("SELECT bf_rhs with aliased join: %v", err)
		}
		if got != "primary_val" {
			t.Fatalf("got %q, want primary_val", got)
		}
	})

	// 11. Explicit FROM / USING alias `AS doc` takes precedence in UPDATE/DELETE WHERE, SET, and RETURNING
	//     even when the source declares both `city` and `doc`.
	t.Run("dml_from_using_as_doc_precedence_where_set_returning", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE dml_doc_tgt (id INT PRIMARY KEY, city TEXT, doc JSONB)`); err != nil {
			t.Fatalf("CREATE dml_doc_tgt: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE dml_doc_src (id INT PRIMARY KEY, city TEXT, doc JSONB)`); err != nil {
			t.Fatalf("CREATE dml_doc_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO dml_doc_tgt VALUES (1, 'init', '{"city":"tgt_col"}'), (2, 'init2', '{"city":"tgt_col2"}')`); err != nil {
			t.Fatalf("INSERT dml_doc_tgt: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO dml_doc_src VALUES (1, 'src_row_city', '{"city":"src_col_city"}'), (2, 'src_row_city2', '{"city":"src_col_city2"}')`); err != nil {
			t.Fatalf("INSERT dml_doc_src: %v", err)
		}
		var retCity, retExtract string
		if err := db.QueryRow(`
			UPDATE dml_doc_tgt AS t
			SET city = doc->>'city'
			FROM dml_doc_src AS doc
			WHERE t.id = doc.id AND doc->>'city' = 'src_row_city'
			RETURNING doc->>'city', JSON_EXTRACT(doc, '$.city')
		`).Scan(&retCity, &retExtract); err != nil {
			t.Fatalf("UPDATE FROM AS doc RETURNING: %v", err)
		}
		if retCity != "src_row_city" || retExtract != "src_row_city" {
			t.Fatalf("UPDATE RETURNING got (%q, %q), want (src_row_city, src_row_city)", retCity, retExtract)
		}
		var storedCity string
		if err := db.QueryRow(`SELECT city FROM dml_doc_tgt WHERE id = 1`).Scan(&storedCity); err != nil {
			t.Fatalf("SELECT updated city: %v", err)
		}
		if storedCity != "src_row_city" {
			t.Fatalf("UPDATE SET city = %q, want src_row_city", storedCity)
		}
		var delRetCity string
		if err := db.QueryRow(`
			DELETE FROM dml_doc_tgt AS t
			USING dml_doc_src AS doc
			WHERE t.id = doc.id AND doc->>'city' = 'src_row_city2'
			RETURNING doc->>'city'
		`).Scan(&delRetCity); err != nil {
			t.Fatalf("DELETE USING AS doc RETURNING: %v", err)
		}
		if delRetCity != "src_row_city2" {
			t.Fatalf("DELETE RETURNING got %q, want src_row_city2", delRetCity)
		}
	})

	ensureAr6552UnnestArr := func(t *testing.T) {
		t.Helper()
		if _, err := mgr.OpenCollection("ar6552_unnest_arr"); err == nil {
			return
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_unnest_arr",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_unnest_arr: %v", err)
		}
		uaCol, _ := mgr.OpenCollection("ar6552_unnest_arr")
		if _, err := uaCol.Insert([]byte("d1"), []byte(`{"id":1,"groups":[{"items":[{"a.b":11,"a":{"b":22}},{"a.b":33,"a":{"b":44}}]}],"[0]":[100,200]}`)); err != nil {
			t.Fatalf("Insert ar6552_unnest_arr: %v", err)
		}
	}
	ensureAr6552UJFixtures := func(t *testing.T) {
		t.Helper()
		if _, err := mgr.OpenCollection("ar6552_uj_docs"); err != nil {
			if _, err := db.Exec(`CREATE TABLE ar6552_uj_docs (id INT PRIMARY KEY, e INT, items INT[])`); err != nil {
				t.Fatalf("CREATE ar6552_uj_docs: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO ar6552_uj_docs VALUES (1, 100, ARRAY[200])`); err != nil {
				t.Fatalf("INSERT ar6552_uj_docs: %v", err)
			}
		}
		if _, err := mgr.OpenCollection("ar6552_uj_rhs"); err != nil {
			if _, err := db.Exec(`CREATE TABLE ar6552_uj_rhs (id INT PRIMARY KEY, label TEXT)`); err != nil {
				t.Fatalf("CREATE ar6552_uj_rhs: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO ar6552_uj_rhs VALUES (100, 'matched_primary'), (200, 'wrong_unnest_elem')`); err != nil {
				t.Fatalf("INSERT ar6552_uj_rhs: %v", err)
			}
		}
	}

	// 12. Autoreview 6552138149 regressions:
	//     - UNNEST array-index traversal (`groups."[0]".items`) alongside literal `"[0]"` key
	//     - Native UNNEST alias projection with dotted key (`u."a.b"` vs `u.a.b`)
	//     - Compiled GROUP BY canonical key: schemaless `"a.b"` == `a.b`, and `t.u.x` != `u.x`
	//     - Extended GROUP BY canonical key: `r.payload."a.b"` != `r.payload.a.b`
	t.Run("autoreview_6552138149_unnest_array_idx_and_groupby_canonical_keys", func(t *testing.T) {
		// 12a. UNNEST array-index traversal + literal "[0]" object key.
		ensureAr6552UnnestArr(t)
		rows, err := db.Query(`SELECT u."a.b", u.a.b FROM ar6552_unnest_arr, UNNEST(groups."[0]".items) AS u ORDER BY u."a.b"`)
		if err != nil {
			t.Fatalf("UNNEST(groups.\"[0]\".items) projection: %v", err)
		}
		type pair struct{ lit, nested int64 }
		var gotPairs []pair
		for rows.Next() {
			var p pair
			if err := rows.Scan(&p.lit, &p.nested); err != nil {
				rows.Close()
				t.Fatalf("scan unnest pair: %v", err)
			}
			gotPairs = append(gotPairs, p)
		}
		rows.Close()
		if len(gotPairs) != 2 || gotPairs[0] != (pair{11, 22}) || gotPairs[1] != (pair{33, 44}) {
			t.Fatalf("UNNEST(groups.\"[0]\".items) got %+v, want [{11 22} {33 44}]", gotPairs)
		}

		// Literal "[0]" object key on the same collection still works.
		var litArrSum int64
		if err := db.QueryRow(`SELECT SUM(v) FROM ar6552_unnest_arr, UNNEST("[0]") AS v`).Scan(&litArrSum); err != nil {
			t.Fatalf("UNNEST(\"[0]\") literal key: %v", err)
		}
		if litArrSum != 300 {
			t.Fatalf("UNNEST(\"[0]\") sum = %d, want 300", litArrSum)
		}

		// 12b. Schemaless GROUP BY "a.b" with SELECT a.b (equivalent nested path)
		//      and primary t.u.x vs unnest u.x remaining distinct in GROUP BY.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_grp_schemaless",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_grp_schemaless: %v", err)
		}
		gsCol, _ := mgr.OpenCollection("ar6552_grp_schemaless")
		if _, err := gsCol.Insert([]byte("g1"), []byte(`{"id":1,"a":{"b":"k1"},"u":{"x":10},"items":[{"x":1},{"x":2}]}`)); err != nil {
			t.Fatalf("Insert g1: %v", err)
		}
		if _, err := gsCol.Insert([]byte("g2"), []byte(`{"id":2,"a":{"b":"k1"},"u":{"x":20},"items":[{"x":1}]}`)); err != nil {
			t.Fatalf("Insert g2: %v", err)
		}
		var grpKey string
		var grpCnt int64
		if err := db.QueryRow(`SELECT a.b, COUNT(*) FROM ar6552_grp_schemaless GROUP BY "a.b"`).Scan(&grpKey, &grpCnt); err != nil {
			t.Fatalf("schemaless GROUP BY \"a.b\" / SELECT a.b: %v", err)
		}
		if grpKey != "k1" || grpCnt != 2 {
			t.Fatalf("schemaless GROUP BY got (%q, %d), want (k1, 2)", grpKey, grpCnt)
		}

		uRows, err := db.Query(`
			SELECT t.u.x, u.x, COUNT(*)
			FROM ar6552_grp_schemaless AS t, UNNEST(t.items) AS u
			GROUP BY t.u.x, u.x
			ORDER BY t.u.x, u.x
		`)
		if err != nil {
			t.Fatalf("GROUP BY t.u.x, u.x: %v", err)
		}
		type triple struct{ primaryX, unnestX, cnt int64 }
		var gotTriples []triple
		for uRows.Next() {
			var tr triple
			if err := uRows.Scan(&tr.primaryX, &tr.unnestX, &tr.cnt); err != nil {
				uRows.Close()
				t.Fatalf("scan t.u.x, u.x: %v", err)
			}
			gotTriples = append(gotTriples, tr)
		}
		uRows.Close()
		wantTriples := []triple{{10, 1, 1}, {10, 2, 1}, {20, 1, 1}}
		if len(gotTriples) != len(wantTriples) || gotTriples[0] != wantTriples[0] || gotTriples[1] != wantTriples[1] || gotTriples[2] != wantTriples[2] {
			t.Fatalf("GROUP BY t.u.x, u.x got %+v, want %+v", gotTriples, wantTriples)
		}

		// 12c. Extended GROUP BY (via STRING_AGG) distinguishes r.payload."a.b" vs r.payload.a.b.
		if _, err := db.Exec(`CREATE TABLE ar6552_ext_l (id INT PRIMARY KEY, fk INT)`); err != nil {
			t.Fatalf("CREATE ar6552_ext_l: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ar6552_ext_r (id INT PRIMARY KEY, payload JSONB)`); err != nil {
			t.Fatalf("CREATE ar6552_ext_r: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar6552_ext_l VALUES (1, 10), (2, 20)`); err != nil {
			t.Fatalf("INSERT ar6552_ext_l: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar6552_ext_r VALUES (10, '{"a.b":"lit_same","a":{"b":"nest_1"}}'), (20, '{"a.b":"lit_same","a":{"b":"nest_2"}}')`); err != nil {
			t.Fatalf("INSERT ar6552_ext_r: %v", err)
		}
		extRows, err := db.Query(`
			SELECT r.payload."a.b", r.payload.a.b, STRING_AGG(CAST(l.id AS TEXT), ',' ORDER BY l.id)
			FROM ar6552_ext_l AS l
			JOIN ar6552_ext_r AS r ON l.fk = r.id
			GROUP BY r.payload."a.b", r.payload.a.b
			ORDER BY r.payload.a.b
		`)
		if err != nil {
			t.Fatalf("extended GROUP BY r.payload.\"a.b\", r.payload.a.b: %v", err)
		}
		type extRow struct{ lit, nest, ids string }
		var gotExt []extRow
		for extRows.Next() {
			var er extRow
			if err := extRows.Scan(&er.lit, &er.nest, &er.ids); err != nil {
				extRows.Close()
				t.Fatalf("scan extRow: %v", err)
			}
			gotExt = append(gotExt, er)
		}
		extRows.Close()
		wantExt := []extRow{{"lit_same", "nest_1", "1"}, {"lit_same", "nest_2", "2"}}
		if len(gotExt) != len(wantExt) || gotExt[0] != wantExt[0] || gotExt[1] != wantExt[1] {
			t.Fatalf("extended GROUP BY got %+v, want %+v", gotExt, wantExt)
		}
	})

	// 13. Autoreview 6552299686 regressions:
	//     - Extended UNNEST array-index traversal via window function (`ROW_NUMBER() OVER ()`)
	//     - Physical table qualification in UNNEST after aliasing (`FROM docs AS d, UNNEST(docs.items)`)
	//     - Primary raw-doc reads stay distinct from a JOIN aliased `AS _doc`
	//     - Qualified primary `t.e` is not decoded as UNNEST element `e` (BYTEA[])
	//     - Primary-qualified JOIN ON key `t.e = r.id` after `UNNEST(...) AS e`
	t.Run("autoreview_6552299686_unnest_extended_and_alias_collisions", func(t *testing.T) {
		ensureAr6552UnnestArr(t)
		ensureAr6552UJFixtures(t)
		// 13a. Extended UNNEST array-index traversal (window forces applyMemUnnest).
		wRows, err := db.Query(`
			SELECT ROW_NUMBER() OVER (ORDER BY u."a.b"), u."a.b", u.a.b
			FROM ar6552_unnest_arr, UNNEST(groups."[0]".items) AS u
			ORDER BY u."a.b"
		`)
		if err != nil {
			t.Fatalf("extended window UNNEST(groups.\"[0]\".items): %v", err)
		}
		type winRow struct{ rn, lit, nested int64 }
		var gotWin []winRow
		for wRows.Next() {
			var wr winRow
			if err := wRows.Scan(&wr.rn, &wr.lit, &wr.nested); err != nil {
				wRows.Close()
				t.Fatalf("scan winRow: %v", err)
			}
			gotWin = append(gotWin, wr)
		}
		wRows.Close()
		if len(gotWin) != 2 || gotWin[0] != (winRow{1, 11, 22}) || gotWin[1] != (winRow{2, 33, 44}) {
			t.Fatalf("extended window UNNEST got %+v, want [{1 11 22} {2 33 44}]", gotWin)
		}

		// 13b. Physical table name qualification in UNNEST after aliasing.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_phys_docs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_phys_docs: %v", err)
		}
		pdCol, _ := mgr.OpenCollection("ar6552_phys_docs")
		if _, err := pdCol.Insert([]byte("p1"), []byte(`{"id":1,"items":[7,8],"ar6552_phys_docs":{"items":[99]}}`)); err != nil {
			t.Fatalf("Insert ar6552_phys_docs: %v", err)
		}
		var physSum int64
		if err := db.QueryRow(`SELECT SUM(e) FROM ar6552_phys_docs AS d CROSS JOIN UNNEST(ar6552_phys_docs.items) AS e`).Scan(&physSum); err != nil {
			t.Fatalf("UNNEST physical table qualifier after alias: %v", err)
		}
		if physSum != 15 {
			t.Fatalf("UNNEST physical qualifier sum = %d, want 15", physSum)
		}

		// 13c. JOIN aliased `AS _doc` must not hijack primary raw-doc reads (`l->>'_id'`, `JSON_EXTRACT(l, '$._id')`).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_doc_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_doc_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_doc_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_doc_rhs: %v", err)
		}
		dlCol, _ := mgr.OpenCollection("ar6552_doc_lhs")
		drCol, _ := mgr.OpenCollection("ar6552_doc_rhs")
		if _, err := dlCol.Insert([]byte("lhs_storage_id"), []byte(`{"id":1,"_id":"lhs_json_id","fk":10}`)); err != nil {
			t.Fatalf("Insert dlCol: %v", err)
		}
		if _, err := drCol.Insert([]byte("rhs_storage_id"), []byte(`{"id":10,"_id":"rhs_json_id"}`)); err != nil {
			t.Fatalf("Insert drCol: %v", err)
		}
		var lhsArrow, rhsArrow, lhsExt, rhsExt string
		if err := db.QueryRow(`
			SELECT l->>'_id', _doc->>'_id', JSON_EXTRACT(l, '$._id'), JSON_EXTRACT(_doc, '$._id')
			FROM ar6552_doc_lhs AS l
			JOIN ar6552_doc_rhs AS _doc ON l.fk = _doc.id
		`).Scan(&lhsArrow, &rhsArrow, &lhsExt, &rhsExt); err != nil {
			t.Fatalf("JOIN AS _doc primary vs foreign raw-doc reads: %v", err)
		}
		if lhsArrow != "lhs_json_id" || rhsArrow != "rhs_json_id" || lhsExt != "lhs_json_id" || rhsExt != "rhs_json_id" {
			t.Fatalf("JOIN AS _doc got (%q, %q, %q, %q), want (lhs_json_id, rhs_json_id, lhs_json_id, rhs_json_id)",
				lhsArrow, rhsArrow, lhsExt, rhsExt)
		}

		// 13d. Qualified primary `t.e` vs BYTEA[] UNNEST element `e` stay distinct,
		//      and primary-qualified JOIN ON `t.e = r.id` after UNNEST matches primary `t.e`.
		if _, err := db.Exec(`CREATE TABLE ar6552_ue_docs (id INT PRIMARY KEY, e INT, items BYTEA[])`); err != nil {
			t.Fatalf("CREATE ar6552_ue_docs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar6552_ue_docs VALUES (1, 42, ARRAY['\x6162'::bytea])`); err != nil {
			t.Fatalf("INSERT ar6552_ue_docs: %v", err)
		}
		var gotPrimE int64
		var gotElem []byte
		if err := db.QueryRow(`SELECT t.e, e FROM ar6552_ue_docs AS t CROSS JOIN UNNEST(t.items) AS e`).Scan(&gotPrimE, &gotElem); err != nil {
			t.Fatalf("SELECT t.e, e with BYTEA[] UNNEST: %v", err)
		}
		if gotPrimE != 42 || string(gotElem) != "ab" {
			t.Fatalf("SELECT t.e, e got (%d, %q), want (42, \"ab\")", gotPrimE, string(gotElem))
		}

		var gotLabel string
		if err := db.QueryRow(`
			SELECT r.label
			FROM ar6552_uj_docs AS t
			CROSS JOIN UNNEST(t.items) AS e
			JOIN ar6552_uj_rhs AS r ON t.e = r.id
		`).Scan(&gotLabel); err != nil {
			t.Fatalf("JOIN ON t.e = r.id after UNNEST AS e: %v", err)
		}
		if gotLabel != "matched_primary" {
			t.Fatalf("JOIN ON t.e = r.id got %q, want matched_primary", gotLabel)
		}
	})

	// 14. Autoreview 6552459906 regressions:
	//     - Transactional SELECT and UPDATE evaluate `_doc->>'_id'` via PrimaryRawDocField
	//     - BSON native UNNEST(groups."[0]".items) matches extended window UNNEST parity
	t.Run("autoreview_6552459906_tx_rawdoc_and_bson_unnest_array_idx", func(t *testing.T) {
		ensureAr6552UnnestArr(t)
		ensureAr6552UJFixtures(t)
		// 14a. Transactional SELECT and UPDATE using `_doc->>'_id'`.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_tx_rawdoc",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_tx_rawdoc: %v", err)
		}
		txCol, _ := mgr.OpenCollection("ar6552_tx_rawdoc")
		if _, err := txCol.Insert([]byte("storage_k1"), []byte(`{"id":1,"_id":"json_inner_1","tag":"before"}`)); err != nil {
			t.Fatalf("Insert txCol: %v", err)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("db.Begin: %v", err)
		}
		var txInnerID string
		if err := tx.QueryRow(`SELECT _doc->>'_id' FROM ar6552_tx_rawdoc WHERE _doc->>'_id' = 'json_inner_1'`).Scan(&txInnerID); err != nil {
			_ = tx.Rollback()
			t.Fatalf("tx SELECT _doc->>'_id': %v", err)
		}
		if txInnerID != "json_inner_1" {
			_ = tx.Rollback()
			t.Fatalf("tx SELECT _doc->>'_id' = %q, want json_inner_1", txInnerID)
		}
		res, err := tx.Exec(`UPDATE ar6552_tx_rawdoc SET tag = 'after' WHERE _doc->>'_id' = 'json_inner_1'`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatalf("tx UPDATE WHERE _doc->>'_id': %v", err)
		}
		if aff, _ := res.RowsAffected(); aff != 1 {
			_ = tx.Rollback()
			t.Fatalf("tx UPDATE RowsAffected = %d, want 1", aff)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx.Commit: %v", err)
		}
		var updatedTag string
		if err := db.QueryRow(`SELECT tag FROM ar6552_tx_rawdoc WHERE id = 1`).Scan(&updatedTag); err != nil {
			t.Fatalf("SELECT updated tag: %v", err)
		}
		if updatedTag != "after" {
			t.Fatalf("updated tag = %q, want after", updatedTag)
		}

		// 14b. BSON native UNNEST(groups."[0]".items) parity with extended window UNNEST,
		//      plus literal "[0]" object key on BSON document.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_bson_unnest",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_bson_unnest: %v", err)
		}
		bCol, _ := mgr.OpenCollection("ar6552_bson_unnest")
		bDoc, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "groups", Value: bson.A{
				bson.D{{Key: "items", Value: bson.A{
					bson.D{{Key: "v", Value: int64(11)}},
					bson.D{{Key: "v", Value: int64(22)}},
				}}},
			}},
			{Key: "[0]", Value: bson.A{int64(100), int64(200)}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal: %v", err)
		}
		if _, err := bCol.Insert([]byte("b1"), bDoc); err != nil {
			t.Fatalf("Insert bDoc: %v", err)
		}
		var nativeSum, extSum, litSum int64
		if err := db.QueryRow(`SELECT SUM(u.v) FROM ar6552_bson_unnest, UNNEST(groups."[0]".items) AS u`).Scan(&nativeSum); err != nil {
			t.Fatalf("native BSON UNNEST(groups.\"[0]\".items): %v", err)
		}
		wRows, err := db.Query(`SELECT ROW_NUMBER() OVER (ORDER BY u.v), u.v FROM ar6552_bson_unnest, UNNEST(groups."[0]".items) AS u ORDER BY u.v`)
		if err != nil {
			t.Fatalf("extended window BSON UNNEST(groups.\"[0]\".items): %v", err)
		}
		for wRows.Next() {
			var rn, v int64
			if err := wRows.Scan(&rn, &v); err != nil {
				wRows.Close()
				t.Fatalf("scan bson window row: %v", err)
			}
			extSum += v
		}
		wRows.Close()
		if err := db.QueryRow(`SELECT SUM(v) FROM ar6552_bson_unnest, UNNEST("[0]") AS v`).Scan(&litSum); err != nil {
			t.Fatalf("native BSON UNNEST(\"[0]\") literal key: %v", err)
		}
		if nativeSum != 33 || extSum != 33 || litSum != 300 {
			t.Fatalf("BSON UNNEST sums = (native=%d, ext=%d, lit=%d), want (33, 33, 300)", nativeSum, extSum, litSum)
		}

		// 14c. Codex P2 (PRRT_kwDOWSOVKs7KO-Og): derived table with ordinary `_doc` column
		//      must still resolve nested `JSON_EXTRACT(d, '$.x.y')` from projected column `x`.
		var gotDerivedNested int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(d, '$.x.y') FROM (SELECT CAST('{"y":7}' AS JSONB) AS x, 'not_json' AS _doc) AS d`).Scan(&gotDerivedNested); err != nil {
			t.Fatalf("JSON_EXTRACT on derived table with non-synthetic _doc column: %v", err)
		}
		if gotDerivedNested != 7 {
			t.Fatalf("derived nested JSON_EXTRACT = %d, want 7", gotDerivedNested)
		}

		// 14d. Overflowing BSON UNNEST index [18446744073709551616] must NOT wrap to 0.
		var overflowCnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar6552_bson_unnest, UNNEST(groups."[18446744073709551616]".items) AS u`).Scan(&overflowCnt); err != nil {
			t.Fatalf("BSON UNNEST overflow index query: %v", err)
		}
		if overflowCnt != 0 {
			t.Fatalf("BSON UNNEST overflow index count = %d, want 0", overflowCnt)
		}

		// 14e. Pre-join UNNEST alias colliding with source column `e` stays distinct from `t.e`
		//      in general JOIN ON predicates, SELECT, and correlated LATERAL joins.
		var gotPrimOn, gotElemOn int64
		var gotOnLabel string
		if err := db.QueryRow(`
			SELECT t.e, e, r.label
			FROM ar6552_uj_docs AS t
			CROSS JOIN UNNEST(t.items) AS e
			JOIN ar6552_uj_rhs AS r ON e = r.id AND t.e = 100
		`).Scan(&gotPrimOn, &gotElemOn, &gotOnLabel); err != nil {
			t.Fatalf("general JOIN ON with pre-join UNNEST alias e: %v", err)
		}
		if gotPrimOn != 100 || gotElemOn != 200 || gotOnLabel != "wrong_unnest_elem" {
			t.Fatalf("general JOIN ON got (t.e=%d, e=%d, label=%q), want (100, 200, wrong_unnest_elem)", gotPrimOn, gotElemOn, gotOnLabel)
		}
		var latPrim, latElem, latIn int64
		if err := db.QueryRow(`
			SELECT t.e, e, s.v
			FROM ar6552_uj_docs AS t
			CROSS JOIN UNNEST(t.items) AS e
			CROSS JOIN LATERAL (SELECT e AS v) AS s
		`).Scan(&latPrim, &latElem, &latIn); err != nil {
			t.Fatalf("correlated LATERAL with pre-join UNNEST alias e: %v", err)
		}
		if latPrim != 100 || latElem != 200 || latIn != 200 {
			t.Fatalf("correlated LATERAL UNNEST alias got (t.e=%d, e=%d, s.v=%d), want (100, 200, 200)", latPrim, latElem, latIn)
		}

		// 14f. Correlated LATERAL reference traversing array element `l.arr."[0]".v`.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_lat_arr",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_lat_arr: %v", err)
		}
		laCol, _ := mgr.OpenCollection("ar6552_lat_arr")
		if _, err := laCol.Insert([]byte("la1"), []byte(`{"arr":[{"v":7}]}`)); err != nil {
			t.Fatalf("Insert la1: %v", err)
		}
		var latArrV int64
		if err := db.QueryRow(`SELECT s.v FROM ar6552_lat_arr AS l CROSS JOIN LATERAL (SELECT l.arr."[0]".v AS v) AS s`).Scan(&latArrV); err != nil {
			t.Fatalf("LATERAL array traversal l.arr.\"[0]\".v: %v", err)
		}
		if latArrV != 7 {
			t.Fatalf("LATERAL array traversal got %d, want 7", latArrV)
		}

		// 14g. Signed-int64 overflow array index [9223372036854775808] must NOT panic in LATERAL or extended UNNEST.
		var bigLat stdsql.NullInt64
		if err := db.QueryRow(`SELECT s.v FROM ar6552_lat_arr AS l CROSS JOIN LATERAL (SELECT l.arr."[9223372036854775808]".v AS v) AS s`).Scan(&bigLat); err != nil {
			t.Fatalf("LATERAL signed-int64 overflow index: %v", err)
		}
		if bigLat.Valid {
			t.Fatalf("LATERAL signed-int64 overflow index = %+v, want NULL", bigLat)
		}
		var bigUnnestCnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER () AS rn, u.v FROM ar6552_unnest_arr, UNNEST(groups."[9223372036854775808]".items) AS u) AS sub`).Scan(&bigUnnestCnt); err != nil {
			t.Fatalf("extended UNNEST signed-int64 overflow index: %v", err)
		}
		if bigUnnestCnt != 0 {
			t.Fatalf("extended UNNEST signed-int64 overflow count = %d, want 0", bigUnnestCnt)
		}

		// 14h. DELETE RETURNING distinguishes declared literal `t."a.b"` from nested `t.a.b`.
		retDotCols := []string{"id", "a.b", "a"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_ret_dot",
			Options: collections.CollectionOptions{
				Engine:          collections.EngineDocument,
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &retDotCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_ret_dot: %v", err)
		}
		retDotCol, _ := mgr.OpenCollection("ar6552_ret_dot")
		if _, err := retDotCol.Insert([]byte("1"), []byte(`{"id":1,"a.b":111,"a":{"b":222}}`)); err != nil {
			t.Fatalf("Insert ar6552_ret_dot: %v", err)
		}
		var retLit, retNest int64
		if err := db.QueryRow(`DELETE FROM ar6552_ret_dot AS t WHERE t.id = 1 RETURNING t."a.b", t.a.b`).Scan(&retLit, &retNest); err != nil {
			t.Fatalf("DELETE RETURNING t.\"a.b\", t.a.b: %v", err)
		}
		if retLit != 111 || retNest != 222 {
			t.Fatalf("DELETE RETURNING got (%d, %d), want (111, 222)", retLit, retNest)
		}

		// 14i. Post-join UNNEST with aliased joined table referenced by physical table name
		//      when primary also has a field with that name (including CTAS materialization).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_pju_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_pju_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_pju_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_pju_rhs: %v", err)
		}
		plCol, _ := mgr.OpenCollection("ar6552_pju_lhs")
		prCol, _ := mgr.OpenCollection("ar6552_pju_rhs")
		if _, err := plCol.Insert([]byte("l1"), []byte(`{"id":1,"ar6552_pju_rhs":{"items":[900,901]}}`)); err != nil {
			t.Fatalf("Insert plCol: %v", err)
		}
		if _, err := prCol.Insert([]byte("r1"), []byte(`{"id":1,"items":[10,20]}`)); err != nil {
			t.Fatalf("Insert prCol: %v", err)
		}
		var pjuSum int64
		if err := db.QueryRow(`
			SELECT SUM(u)
			FROM ar6552_pju_lhs AS l
			JOIN ar6552_pju_rhs AS r ON l.id = r.id
			CROSS JOIN UNNEST(ar6552_pju_rhs.items) AS u
		`).Scan(&pjuSum); err != nil {
			t.Fatalf("post-join UNNEST physical join name after alias: %v", err)
		}
		if pjuSum != 30 {
			t.Fatalf("post-join UNNEST sum = %d, want 30 (from rhs, not lhs.ar6552_pju_rhs)", pjuSum)
		}
		if _, err := db.Exec(`
			CREATE TABLE ar6552_pju_ctas AS
			SELECT u AS val
			FROM ar6552_pju_lhs AS l
			JOIN ar6552_pju_rhs AS r ON l.id = r.id
			CROSS JOIN UNNEST(ar6552_pju_rhs.items) AS u
		`); err != nil {
			t.Fatalf("CTAS post-join UNNEST physical join name: %v", err)
		}
		var ctasSum int64
		if err := db.QueryRow(`SELECT SUM(val) FROM ar6552_pju_ctas`).Scan(&ctasSum); err != nil {
			t.Fatalf("SELECT SUM(val) from CTAS: %v", err)
		}
		if ctasSum != 30 {
			t.Fatalf("CTAS post-join UNNEST sum = %d, want 30", ctasSum)
		}

		// 14j. INSERT, UPDATE, UPDATE...FROM, and DELETE RETURNING all keep literal t."a.b" distinct from nested t.a.b.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_ret_dml",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_ret_dml: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ar6552_ret_src (id INT PRIMARY KEY, delta INT)`); err != nil {
			t.Fatalf("CREATE ar6552_ret_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar6552_ret_src (id, delta) VALUES (1, 10)`); err != nil {
			t.Fatalf("INSERT ar6552_ret_src: %v", err)
		}
		var insLit, insNest int64
		if err := db.QueryRow(`INSERT INTO ar6552_ret_dml (_doc) VALUES ('{"id":1,"a.b":101,"a":{"b":202}}') RETURNING ar6552_ret_dml."a.b", ar6552_ret_dml.a.b`).Scan(&insLit, &insNest); err != nil {
			t.Fatalf("INSERT RETURNING ar6552_ret_dml.\"a.b\", ar6552_ret_dml.a.b: %v", err)
		}
		if insLit != 101 || insNest != 202 {
			t.Fatalf("INSERT RETURNING got (%d, %d), want (101, 202)", insLit, insNest)
		}
		var updLit, updNest int64
		if err := db.QueryRow(`UPDATE ar6552_ret_dml AS t SET tag = 'u1' WHERE t.id = 1 RETURNING t."a.b", t.a.b`).Scan(&updLit, &updNest); err != nil {
			t.Fatalf("UPDATE RETURNING t.\"a.b\", t.a.b: %v", err)
		}
		if updLit != 101 || updNest != 202 {
			t.Fatalf("UPDATE RETURNING got (%d, %d), want (101, 202)", updLit, updNest)
		}
		var updFromLit, updFromNest int64
		if err := db.QueryRow(`UPDATE ar6552_ret_dml AS t SET tag = 'u2' FROM ar6552_ret_src AS s WHERE t.id = s.id RETURNING t."a.b", t.a.b`).Scan(&updFromLit, &updFromNest); err != nil {
			t.Fatalf("UPDATE FROM RETURNING t.\"a.b\", t.a.b: %v", err)
		}
		if updFromLit != 101 || updFromNest != 202 {
			t.Fatalf("UPDATE FROM RETURNING got (%d, %d), want (101, 202)", updFromLit, updFromNest)
		}
		var delLit, delNest int64
		if err := db.QueryRow(`DELETE FROM ar6552_ret_dml AS t WHERE t.id = 1 RETURNING t."a.b", t.a.b`).Scan(&delLit, &delNest); err != nil {
			t.Fatalf("DELETE RETURNING ar6552_ret_dml t.\"a.b\", t.a.b: %v", err)
		}
		if delLit != 101 || delNest != 202 {
			t.Fatalf("DELETE RETURNING ar6552_ret_dml got (%d, %d), want (101, 202)", delLit, delNest)
		}

		// 14k. Legacy BSON UnnestSpec.Path ("arr.0.items", PathParts == nil) preserves numeric array traversal.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_bson_legacy_num",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_bson_legacy_num: %v", err)
		}
		bsonLegCol, _ := mgr.OpenCollection("ar6552_bson_legacy_num")
		bsonLegDoc, err := bson.Marshal(bson.D{
			{Key: "arr", Value: bson.A{
				bson.D{{Key: "items", Value: bson.A{int64(7), int64(8)}}},
			}},
		})
		if err != nil {
			t.Fatalf("bson.Marshal legacy num: %v", err)
		}
		if _, err := bsonLegCol.Insert([]byte("b1"), bsonLegDoc); err != nil {
			t.Fatalf("Insert bsonLegCol: %v", err)
		}
		legCP, err := query.Compile(bsonLegCol, mgr, query.QueryPlan{
			CollectionName: "ar6552_bson_legacy_num",
			Unnest:         &query.UnnestSpec{Path: "arr.0.items", Alias: "u"},
			PostProject:    []query.NamedExpr{{Name: "v", Expr: query.Field("u")}},
		}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("Compile legacy BSON UnnestSpec.Path: %v", err)
		}
		legRes, err := legCP.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute legacy BSON UnnestSpec.Path: %v", err)
		}
		if len(legRes.Rows) != 2 || legRes.Rows[0].Values[0].I64 != 7 || legRes.Rows[1].Values[0].I64 != 8 {
			t.Fatalf("legacy BSON arr.0.items got %+v, want [7, 8]", legRes.Rows)
		}
		// SQL route UNNEST(arr."0".items) over BSON also traverses canonical numeric array segment.
		var sqlBsonSum int64
		if err := db.QueryRow(`SELECT SUM(u) FROM ar6552_bson_legacy_num, UNNEST(arr."0".items) AS u`).Scan(&sqlBsonSum); err != nil {
			t.Fatalf("SQL BSON UNNEST(arr.\"0\".items): %v", err)
		}
		if sqlBsonSum != 15 {
			t.Fatalf("SQL BSON UNNEST(arr.\"0\".items) sum = %d, want 15", sqlBsonSum)
		}

		// 14l. Quoted dotted join alias "payload.child" must NOT shadow primary _doc->'payload'->'child' or JSON_EXTRACT(_doc, '$.payload.child').
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_dotted_alias_lhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_dotted_alias_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_dotted_alias_rhs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_dotted_alias_rhs: %v", err)
		}
		daLhs, _ := mgr.OpenCollection("ar6552_dotted_alias_lhs")
		daRhs, _ := mgr.OpenCollection("ar6552_dotted_alias_rhs")
		if _, err := daLhs.Insert([]byte("d1"), []byte(`{"id":1,"payload":{"child":"from_primary"}}`)); err != nil {
			t.Fatalf("Insert daLhs: %v", err)
		}
		if _, err := daRhs.Insert([]byte("d1"), []byte(`{"id":1,"x":"from_join"}`)); err != nil {
			t.Fatalf("Insert daRhs: %v", err)
		}
		var arrowVal, extractVal string
		if err := db.QueryRow(`
			SELECT _doc->'payload'->>'child', JSON_EXTRACT(_doc, '$.payload.child')
			FROM ar6552_dotted_alias_lhs AS l
			JOIN ar6552_dotted_alias_rhs AS "payload.child" ON l.id = "payload.child".id
		`).Scan(&arrowVal, &extractVal); err != nil {
			t.Fatalf("dotted join alias primary JSON extraction: %v", err)
		}
		if arrowVal != "from_primary" || extractVal != "from_primary" {
			t.Fatalf("dotted join alias shadowed primary JSON: arrow=%q extract=%q, want from_primary", arrowVal, extractVal)
		}

		// 14m. Extended CTE predicate parses base JSON-text slot (j.k = 1) while staying strict for nested string fields.
		var cteHits int64
		if err := db.QueryRow(`
			WITH c AS (SELECT '{"k":1,"nested":"{\"m\":2}"}' AS j)
			SELECT COUNT(*) FROM c WHERE j.k = 1
		`).Scan(&cteHits); err != nil {
			t.Fatalf("CTE base JSON-text predicate WHERE j.k = 1: %v", err)
		}
		if cteHits != 1 {
			t.Fatalf("CTE WHERE j.k = 1 got %d rows, want 1", cteHits)
		}
		var cteStrictHits int64
		if err := db.QueryRow(`
			WITH c AS (SELECT '{"k":1,"nested":"{\"m\":2}"}' AS j)
			SELECT COUNT(*) FROM c WHERE j.nested.m = 2
		`).Scan(&cteStrictHits); err != nil {
			t.Fatalf("CTE nested JSON-text strict predicate WHERE j.nested.m = 2: %v", err)
		}
		if cteStrictHits != 0 {
			t.Fatalf("CTE WHERE j.nested.m = 2 got %d rows, want 0 (nested string must stay strict)", cteStrictHits)
		}

		// 14n. Unaliased derived table with dotted column "a.b" keeps UNNEST("a.b") distinct from nested UNNEST(a.b).
		var unaliasedLit int64
		if err := db.QueryRow(`SELECT e FROM (SELECT ARRAY[2] AS "a.b"), UNNEST("a.b") AS e`).Scan(&unaliasedLit); err != nil {
			t.Fatalf("unaliased derived UNNEST(\"a.b\"): %v", err)
		}
		if unaliasedLit != 2 {
			t.Fatalf("unaliased derived UNNEST(\"a.b\") = %d, want 2", unaliasedLit)
		}
		var unaliasedNestedCnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT ARRAY[2] AS "a.b"), UNNEST(a.b) AS e`).Scan(&unaliasedNestedCnt); err != nil {
			t.Fatalf("unaliased derived UNNEST(a.b): %v", err)
		}
		if unaliasedNestedCnt != 0 {
			t.Fatalf("unaliased derived UNNEST(a.b) count = %d, want 0", unaliasedNestedCnt)
		}

		// 14o. Post-join quoted UNNEST("l.items") resolves literal column "l.items"
		//      distinct from qualified l.items (both when literal is present and absent).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_qu_lhs_both",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_qu_lhs_both: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_qu_lhs_only_items",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_qu_lhs_only_items: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ar6552_qu_rhs (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("CREATE ar6552_qu_rhs: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar6552_qu_rhs VALUES (1)`); err != nil {
			t.Fatalf("INSERT ar6552_qu_rhs: %v", err)
		}
		quBoth, _ := mgr.OpenCollection("ar6552_qu_lhs_both")
		if _, err := quBoth.Insert([]byte("b1"), []byte(`{"id":1,"items":[1],"l.items":[2]}`)); err != nil {
			t.Fatalf("Insert quBoth: %v", err)
		}
		quOnly, _ := mgr.OpenCollection("ar6552_qu_lhs_only_items")
		if _, err := quOnly.Insert([]byte("o1"), []byte(`{"id":1,"items":[1]}`)); err != nil {
			t.Fatalf("Insert quOnly: %v", err)
		}
		var quPresent int64
		if err := db.QueryRow(`SELECT e FROM ar6552_qu_lhs_both AS l JOIN ar6552_qu_rhs AS r ON l.id = r.id, UNNEST("l.items") AS e`).Scan(&quPresent); err != nil {
			t.Fatalf("post-join UNNEST(\"l.items\") present: %v", err)
		}
		if quPresent != 2 {
			t.Fatalf("post-join UNNEST(\"l.items\") present = %d, want 2", quPresent)
		}
		var quAbsentCnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar6552_qu_lhs_only_items AS l JOIN ar6552_qu_rhs AS r ON l.id = r.id, UNNEST("l.items") AS e`).Scan(&quAbsentCnt); err != nil {
			t.Fatalf("post-join UNNEST(\"l.items\") absent: %v", err)
		}
		if quAbsentCnt != 0 {
			t.Fatalf("post-join UNNEST(\"l.items\") absent count = %d, want 0", quAbsentCnt)
		}

		// 14p. Codex P2 regression: correlated LATERAL over derived CAST(... AS JSONB)
		//      decodes base JSON text while preserving strict nested traversal.
		var latDerivedV int64
		if err := db.QueryRow(`SELECT s.v FROM (SELECT CAST('{"v":7}' AS JSONB) AS payload) AS l CROSS JOIN LATERAL (SELECT l.payload.v AS v) AS s`).Scan(&latDerivedV); err != nil {
			t.Fatalf("LATERAL derived JSONB l.payload.v: %v", err)
		}
		if latDerivedV != 7 {
			t.Fatalf("LATERAL derived JSONB l.payload.v = %d, want 7", latDerivedV)
		}

		// 14q. Autoreview regressions:
		//   (1) Missing quoted UNNEST("a.b") in materialized path must NOT split
		//       and expand nested a.b (matches native UNNEST).
		//   (2) Materialized BSON UNNEST(arr."0".items) with window function
		//       matches native canonical numeric array index traversal.
		//   (3) Compound predicate payload.x = 7 parses derived JSON-text slot
		//       even when joined with a document source whose own string field
		//       remains opaque.
		//   (4) JSON_EXTRACT(d, '$.payload.x') and JSON_EXTRACT(d.payload, '$.x')
		//       both parse JSON text in a derived row while document string fields
		//       remain opaque.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6552_nested_ab_doc",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6552_nested_ab_doc: %v", err)
		}
		nabCol, _ := mgr.OpenCollection("ar6552_nested_ab_doc")
		if _, err := nabCol.Insert([]byte("n1"), []byte(`{"id":1,"a":{"b":[10,20]},"s":"{\"x\":7}"}`)); err != nil {
			t.Fatalf("Insert ar6552_nested_ab_doc: %v", err)
		}
		var quotedMissingNative, quotedMissingWin int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar6552_nested_ab_doc, UNNEST("a.b") AS e`).Scan(&quotedMissingNative); err != nil {
			t.Fatalf("native UNNEST(\"a.b\") missing literal: %v", err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM (SELECT ROW_NUMBER() OVER () AS rn, e FROM ar6552_nested_ab_doc, UNNEST("a.b") AS e) AS q`).Scan(&quotedMissingWin); err != nil {
			t.Fatalf("window UNNEST(\"a.b\") missing literal: %v", err)
		}
		if quotedMissingNative != 0 || quotedMissingWin != 0 {
			t.Fatalf("missing quoted UNNEST(\"a.b\") got native=%d window=%d, want 0/0", quotedMissingNative, quotedMissingWin)
		}

		// BSON numeric array index parity between native and window/materialized UNNEST.
		var bsonWinSum int64
		if err := db.QueryRow(`SELECT SUM(u) FROM (SELECT ROW_NUMBER() OVER () AS rn, u FROM ar6552_bson_legacy_num, UNNEST(arr."0".items) AS u) AS q`).Scan(&bsonWinSum); err != nil {
			t.Fatalf("window BSON UNNEST(arr.\"0\".items): %v", err)
		}
		if bsonWinSum != 15 {
			t.Fatalf("window BSON UNNEST(arr.\"0\".items) sum = %d, want 15", bsonWinSum)
		}

		// Derived JSON-text slot joined with document source: derived payload.x = 7 matches
		// while document string s.x remains opaque (NULL).
		var joinedDerivedHits, joinedDocStrHits int64
		if err := db.QueryRow(`
			SELECT COUNT(*)
			FROM (SELECT 1 AS id, '{"x":7}' AS payload) AS d
			JOIN ar6552_nested_ab_doc AS t ON d.id = t.id
			WHERE payload.x = 7
		`).Scan(&joinedDerivedHits); err != nil {
			t.Fatalf("joined derived payload.x = 7: %v", err)
		}
		if joinedDerivedHits != 1 {
			t.Fatalf("joined derived payload.x = 7 got %d, want 1", joinedDerivedHits)
		}
		if err := db.QueryRow(`
			SELECT COUNT(*)
			FROM (SELECT 1 AS id, '{"x":7}' AS payload) AS d
			JOIN ar6552_nested_ab_doc AS t ON d.id = t.id
			WHERE s.x = 7
		`).Scan(&joinedDocStrHits); err != nil {
			t.Fatalf("joined doc string s.x = 7: %v", err)
		}
		if joinedDocStrHits != 0 {
			t.Fatalf("joined doc string s.x = 7 got %d, want 0 (doc string must remain opaque)", joinedDocStrHits)
		}

		// JSON_EXTRACT(d, '$.payload.x') and JSON_EXTRACT(d.payload, '$.x') both return 7
		// for derived rows, while document string field t.s remains opaque.
		var exRow, exCol int64
		var exDocStr stdsql.NullInt64
		if err := db.QueryRow(`
			SELECT JSON_EXTRACT(d, '$.payload.x'), JSON_EXTRACT(d.payload, '$.x'), t.s.x + 0
			FROM (SELECT 1 AS id, '{"x":7}' AS payload) AS d
			JOIN ar6552_nested_ab_doc AS t ON d.id = t.id
		`).Scan(&exRow, &exCol, &exDocStr); err != nil {
			t.Fatalf("JSON_EXTRACT derived row vs col vs doc string: %v", err)
		}
		if exRow != 7 || exCol != 7 || exDocStr.Valid {
			t.Fatalf("JSON_EXTRACT got row=%d col=%d docStr=%+v, want (7, 7, NULL)", exRow, exCol, exDocStr)
		}

		// 14r. Autoreview 6553738693 regressions:
		//   (1) UNNEST(items) AS _doc honors the UNNEST alias in _doc->>'name' and JSON_EXTRACT(_doc, '$.name').
		//   (2) Numeric UNNEST(arr."0".items) is consistent across JSON, TemplateV1, BSON, and native/window executors.
		//   (3) UNNEST("public".a.b) keeps "public" in path when "a" is not a visible source.
		//   (4) CTAS with UNNEST("cells.label") uses PathIdent.Parts so BYTEA[] column `cells` does not force BSON.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6553_unnest_doc_alias",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6553_unnest_doc_alias: %v", err)
		}
		udaCol, _ := mgr.OpenCollection("ar6553_unnest_doc_alias")
		if _, err := udaCol.Insert([]byte("u1"), []byte(`{"id":1,"name":"row_name","items":[{"name":"elem_name"}]}`)); err != nil {
			t.Fatalf("Insert ar6553_unnest_doc_alias: %v", err)
		}
		var uArrow, uExtract string
		var uRN int64
		if err := db.QueryRow(`
			SELECT _doc->>'name', JSON_EXTRACT(_doc, '$.name'), ROW_NUMBER() OVER ()
			FROM ar6553_unnest_doc_alias, UNNEST(items) AS _doc
		`).Scan(&uArrow, &uExtract, &uRN); err != nil {
			t.Fatalf("extended UNNEST AS _doc: %v", err)
		}
		if uArrow != "elem_name" || uExtract != "elem_name" {
			t.Fatalf("UNNEST AS _doc read wrong target: arrow=%q extract=%q, want elem_name", uArrow, uExtract)
		}

		// Consistent numeric UNNEST(arr."0".items) across JSON and TemplateV1 (native + window).
		for _, tc := range []struct {
			name string
			fmt  collections.DocumentFormat
		}{
			{name: "ar6553_num_json", fmt: collections.DocumentFormatJSON},
			{name: "ar6553_num_tv1", fmt: collections.DocumentFormatTemplateV1},
		} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: tc.name,
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: tc.fmt,
				},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", tc.name, err)
			}
			nc, _ := mgr.OpenCollection(tc.name)
			rawDoc := []byte(`{"id":1,"arr":[{"items":[7,8]}]}`)
			if tc.fmt == collections.DocumentFormatTemplateV1 {
				var enc collections.TemplateV1Encoder
				encoded, err := enc.EncodeDocumentJSON(rawDoc)
				if err != nil {
					t.Fatalf("EncodeDocumentJSON %s: %v", tc.name, err)
				}
				if _, err := nc.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("k1")}, [][]byte{encoded}, &enc); err != nil {
					t.Fatalf("InsertBatchWithTemplateV1Encoder %s: %v", tc.name, err)
				}
			} else if _, err := nc.Insert([]byte("k1"), rawDoc); err != nil {
				t.Fatalf("Insert %s: %v", tc.name, err)
			}
			var natSum, winSum int64
			if err := db.QueryRow(`SELECT SUM(u) FROM ` + tc.name + `, UNNEST(arr."0".items) AS u`).Scan(&natSum); err != nil {
				t.Fatalf("native %s UNNEST(arr.\"0\".items): %v", tc.name, err)
			}
			if err := db.QueryRow(`SELECT SUM(u) FROM (SELECT ROW_NUMBER() OVER () AS rn, u FROM ` + tc.name + `, UNNEST(arr."0".items) AS u) AS q`).Scan(&winSum); err != nil {
				t.Fatalf("window %s UNNEST(arr.\"0\".items): %v", tc.name, err)
			}
			if natSum != 15 || winSum != 15 {
				t.Fatalf("%s UNNEST(arr.\"0\".items) sums = (native=%d, window=%d), want (15, 15)", tc.name, natSum, winSum)
			}
		}

		// UNNEST("public".a.b) keeps "public" in path when "a" is not a visible source.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar6553_public_path_doc",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar6553_public_path_doc: %v", err)
		}
		ppCol, _ := mgr.OpenCollection("ar6553_public_path_doc")
		if _, err := ppCol.Insert([]byte("p1"), []byte(`{"id":1,"a":{"b":[99]},"public":{"a":{"b":[42]}}}`)); err != nil {
			t.Fatalf("Insert ar6553_public_path_doc: %v", err)
		}
		var ppNat, ppWin int64
		if err := db.QueryRow(`SELECT e FROM ar6553_public_path_doc, UNNEST("public".a.b) AS e`).Scan(&ppNat); err != nil {
			t.Fatalf("native UNNEST(\"public\".a.b): %v", err)
		}
		if err := db.QueryRow(`SELECT e FROM (SELECT ROW_NUMBER() OVER () AS rn, e FROM ar6553_public_path_doc, UNNEST("public".a.b) AS e) AS q`).Scan(&ppWin); err != nil {
			t.Fatalf("window UNNEST(\"public\".a.b): %v", err)
		}
		if ppNat != 42 || ppWin != 42 {
			t.Fatalf("UNNEST(\"public\".a.b) got (native=%d, window=%d), want (42, 42)", ppNat, ppWin)
		}

		// CTAS with UNNEST("cells.label") preserves literal PathIdent.Parts and allows JSON destination.
		if _, err := db.Exec(`
			CREATE TABLE ar6553_ctas_lit_unnest
			ENGINE = document WITH (document_format = 'json')
			AS SELECT e FROM (SELECT ARRAY[E'\\xdeadbeef'::BYTEA] AS cells, ARRAY[11, 22] AS "cells.label") AS s, UNNEST("cells.label") AS e
		`); err != nil {
			t.Fatalf("CTAS JSON with UNNEST(\"cells.label\") alongside BYTEA[] cells: %v", err)
		}
		var ctasLitSum int64
		if err := db.QueryRow(`SELECT SUM(e) FROM ar6553_ctas_lit_unnest`).Scan(&ctasLitSum); err != nil {
			t.Fatalf("SELECT ar6553_ctas_lit_unnest: %v", err)
		}
		if ctasLitSum != 33 {
			t.Fatalf("ar6553_ctas_lit_unnest sum = %d, want 33", ctasLitSum)
		}
	})

	t.Run("bson_whole_document_json_extract_preserves_binary_array_and_reserved", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_je",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_je: %v", err)
		}
		col, err := mgr.OpenCollection("ar_bson_je")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_je: %v", err)
		}
		wantBin := []byte{0xde, 0xad, 0xbe, 0xef}
		wantArrBin := []byte{0xca, 0xfe, 0xba, 0xbe}
		oid, err := bson.ObjectIDFromHex("65f1a2b3c4d5e6f708192a3b")
		if err != nil {
			t.Fatalf("ObjectIDFromHex: %v", err)
		}
		whenDT := bson.DateTime(1710000000000)
		rawDoc, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "payload", Value: bson.D{
				{Key: "bin", Value: bson.Binary{Subtype: 0x05, Data: wantBin}},
			}},
			{Key: "items", Value: bson.A{
				bson.D{
					{Key: "bin", Value: bson.Binary{Subtype: 0x04, Data: wantArrBin}},
					{Key: "oid", Value: oid},
					{Key: "when", Value: whenDT},
				},
			}},
			{Key: "_score", Value: bson.Binary{Subtype: 0x05, Data: []byte{0x01, 0x02}}},
		})
		if err != nil {
			t.Fatalf("marshal bson: %v", err)
		}
		if _, err := col.Insert([]byte("b1"), rawDoc); err != nil {
			t.Fatalf("insert bson: %v", err)
		}

		checkBytes := func(label string, got, want []byte) {
			t.Helper()
			if !bytes.Equal(got, want) {
				t.Fatalf("%s = %x (%q), want %x", label, got, string(got), want)
			}
		}

		// 1. Streaming path (simple nested, array path, literal reserved _score,
		//    ObjectID wrapper path $.items[0].oid.$oid, and DateTime leaf/container parity).
		var sBin, sArrBin, sScore []byte
		var sOidHex, sWhenDate, sItem0 string
		var sWhen int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(t, '$.payload.bin'), JSON_EXTRACT(t, '$.items[0].bin'), JSON_EXTRACT(t, '$._score'), JSON_EXTRACT(_doc, '$.items[0].oid.$oid'), JSON_EXTRACT(_doc, '$.items[0].when'), JSON_EXTRACT(_doc, '$.items[0].when.$date'), JSON_EXTRACT(_doc, '$.items[0]') FROM ar_bson_je t`).Scan(&sBin, &sArrBin, &sScore, &sOidHex, &sWhen, &sWhenDate, &sItem0); err != nil {
			t.Fatalf("streaming BSON JSON_EXTRACT: %v", err)
		}
		checkBytes("streaming payload.bin", sBin, wantBin)
		checkBytes("streaming items[0].bin", sArrBin, wantArrBin)
		checkBytes("streaming _score", sScore, []byte{0x01, 0x02})
		if sOidHex != "65f1a2b3c4d5e6f708192a3b" {
			t.Fatalf("streaming items[0].oid.$oid = %q, want 65f1a2b3c4d5e6f708192a3b", sOidHex)
		}
		if sWhen != 1710000000000 {
			t.Fatalf("streaming items[0].when = %d, want 1710000000000", sWhen)
		}
		if !strings.Contains(sWhenDate, "2024-03-09") {
			t.Fatalf("streaming items[0].when.$date = %q, want ISO-8601 date string", sWhenDate)
		}
		if !strings.Contains(sItem0, `"$date"`) || !strings.Contains(sItem0, `"$oid"`) {
			t.Fatalf("streaming items[0] container = %q, want relaxed ExtJSON $date and $oid wrappers", sItem0)
		}

		// 2. In-memory path (window forces memTable loader) must match streaming parity.
		var mBin, mArrBin, mScore []byte
		var mOidHex, mWhenDate, mItem0 string
		var rn, mWhen int64
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(t, '$.payload.bin'), JSON_EXTRACT(t, '$.items[0].bin'), JSON_EXTRACT(t, '$._score'), JSON_EXTRACT(_doc, '$.items[0].oid.$oid'), JSON_EXTRACT(_doc, '$.items[0].when'), JSON_EXTRACT(_doc, '$.items[0].when.$date'), JSON_EXTRACT(_doc, '$.items[0]') FROM ar_bson_je t`).Scan(&rn, &mBin, &mArrBin, &mScore, &mOidHex, &mWhen, &mWhenDate, &mItem0); err != nil {
			t.Fatalf("in-memory BSON JSON_EXTRACT: %v", err)
		}
		checkBytes("in-memory payload.bin", mBin, wantBin)
		checkBytes("in-memory items[0].bin", mArrBin, wantArrBin)
		checkBytes("in-memory _score", mScore, []byte{0x01, 0x02})
		if mOidHex != sOidHex || mWhen != sWhen || mWhenDate != sWhenDate || mItem0 != sItem0 {
			t.Fatalf("in-memory vs streaming parity mismatch: oid=(%q,%q) when=(%d,%d) $date=(%q,%q) item0=(%q,%q)", mOidHex, sOidHex, mWhen, sWhen, mWhenDate, sWhenDate, mItem0, sItem0)
		}

		// 3. Transaction in-memory path.
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		var tBin, tArrBin, tScore []byte
		var tOidHex string
		var tWhen int64
		if err := tx.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(t, '$.payload.bin'), JSON_EXTRACT(t, '$.items[0].bin'), JSON_EXTRACT(t, '$._score'), JSON_EXTRACT(_doc, '$.items[0].oid.$oid'), JSON_EXTRACT(_doc, '$.items[0].when') FROM ar_bson_je t`).Scan(&rn, &tBin, &tArrBin, &tScore, &tOidHex, &tWhen); err != nil {
			t.Fatalf("txn in-memory BSON JSON_EXTRACT: %v", err)
		}
		checkBytes("txn payload.bin", tBin, wantBin)
		checkBytes("txn items[0].bin", tArrBin, wantArrBin)
		checkBytes("txn _score", tScore, []byte{0x01, 0x02})
		if tOidHex != sOidHex || tWhen != sWhen {
			t.Fatalf("txn vs streaming parity mismatch: oid=(%q,%q) when=(%d,%d)", tOidHex, sOidHex, tWhen, sWhen)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}

		// 4. RETURNING path.
		var rBin, rArrBin, rScore []byte
		var rOidHex string
		var rWhen int64
		if err := db.QueryRow(`UPDATE ar_bson_je SET id = 1 WHERE id = 1 RETURNING JSON_EXTRACT(_doc, '$.payload.bin'), JSON_EXTRACT(_doc, '$.items[0].bin'), JSON_EXTRACT(_doc, '$._score'), JSON_EXTRACT(_doc, '$.items[0].oid.$oid'), JSON_EXTRACT(_doc, '$.items[0].when')`).Scan(&rBin, &rArrBin, &rScore, &rOidHex, &rWhen); err != nil {
			t.Fatalf("RETURNING BSON JSON_EXTRACT: %v", err)
		}
		checkBytes("RETURNING payload.bin", rBin, wantBin)
		checkBytes("RETURNING items[0].bin", rArrBin, wantArrBin)
		checkBytes("RETURNING _score", rScore, []byte{0x01, 0x02})
		if rOidHex != sOidHex || rWhen != sWhen {
			t.Fatalf("RETURNING vs streaming parity mismatch: oid=(%q,%q) when=(%d,%d)", rOidHex, sOidHex, rWhen, sWhen)
		}

		// 5. UPDATE RETURNING preflight must refresh the typed BSON slot so
		//    post-update division by zero is rejected BEFORE mutating the row.
		var divRes float64
		if err := db.QueryRow(`UPDATE ar_bson_je SET id = 0 WHERE _id = 'b1' RETURNING DIV(1, JSON_EXTRACT(_doc, '$.id'))`).Scan(&divRes); err == nil {
			t.Fatalf("expected UPDATE RETURNING DIV(1, JSON_EXTRACT(_doc, '$.id')) with new id=0 to fail in preflight, got %v", divRes)
		}
		var afterID int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.id') FROM ar_bson_je WHERE _id = 'b1'`).Scan(&afterID); err != nil {
			t.Fatalf("SELECT after failed UPDATE RETURNING preflight: %v", err)
		}
		if afterID != 1 {
			t.Fatalf("failed UPDATE RETURNING preflight mutated row: got id=%d, want 1", afterID)
		}
	})

	t.Run("bson_autoreview_d599a385_parity_mixed_joins_extjson_declared_and_budget", func(t *testing.T) {
		mgr, cleanup := openTestManager(t)
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		oid, err := bson.ObjectIDFromHex("65f1a2b3c4d5e6f708192a3b")
		if err != nil {
			t.Fatalf("ObjectIDFromHex: %v", err)
		}
		whenDT := bson.NewDateTimeFromTime(time.Date(2025, 4, 5, 6, 7, 8, 0, time.UTC))
		wantBin := []byte{0xDE, 0xAD, 0xBE, 0xEF}

		// 1. Simple static DateTime path + Undefined + non-finite Double (scalar & nested)
		//    must produce identical relaxed Extended JSON across streaming & materialized plans.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_ext",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_ext: %v", err)
		}
		extCol, err := mgr.OpenCollection("ar_bson_ext")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_ext: %v", err)
		}
		extRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "when", Value: whenDT},
			{Key: "undef", Value: bson.Undefined{}},
			{Key: "nanv", Value: math.NaN()},
			{Key: "infv", Value: math.Inf(1)},
			{Key: "nested", Value: bson.D{
				{Key: "u", Value: bson.Undefined{}},
				{Key: "when", Value: whenDT},
				{Key: "arr", Value: bson.A{math.NaN(), math.Inf(-1)}},
			}},
			{Key: "items", Value: bson.A{
				bson.D{
					{Key: "oid", Value: oid},
					{Key: "bin", Value: bson.Binary{Subtype: 0x05, Data: wantBin}},
				},
			}},
		})
		if err != nil {
			t.Fatalf("marshal ar_bson_ext: %v", err)
		}
		if _, err := extCol.Insert([]byte("e1"), extRaw); err != nil {
			t.Fatalf("insert ar_bson_ext: %v", err)
		}

		var sWhen, sWhenPlus1 int64
		var sWhenDate, sUndef, sNaN, sInf, sNested string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.when'), JSON_EXTRACT(_doc, '$.when') + 1, JSON_EXTRACT(_doc, '$.when.$date'), JSON_EXTRACT(_doc, '$.undef'), JSON_EXTRACT(_doc, '$.nanv'), JSON_EXTRACT(_doc, '$.infv'), JSON_EXTRACT(_doc, '$.nested') FROM ar_bson_ext`).Scan(&sWhen, &sWhenPlus1, &sWhenDate, &sUndef, &sNaN, &sInf, &sNested); err != nil {
			t.Fatalf("streaming ar_bson_ext: %v", err)
		}
		if sWhen != int64(whenDT) || sWhenPlus1 != int64(whenDT)+1 {
			t.Fatalf("streaming $.when = (%d, +1=%d), want (%d, %d)", sWhen, sWhenPlus1, int64(whenDT), int64(whenDT)+1)
		}
		if !strings.Contains(sWhenDate, "2025-04-05T06:07:08") {
			t.Fatalf("streaming $.when.$date = %q, want ISO-8601 date string", sWhenDate)
		}
		if !strings.Contains(sUndef, `"$undefined"`) {
			t.Fatalf("streaming $.undef = %q, want relaxed ExtJSON $undefined", sUndef)
		}
		if !strings.Contains(sNaN, `"$numberDouble"`) || !strings.Contains(sNaN, `NaN`) {
			t.Fatalf("streaming $.nanv = %q, want relaxed ExtJSON $numberDouble NaN", sNaN)
		}
		if !strings.Contains(sInf, `"$numberDouble"`) || !strings.Contains(sInf, `Infinity`) {
			t.Fatalf("streaming $.infv = %q, want relaxed ExtJSON $numberDouble Infinity", sInf)
		}
		if !strings.Contains(sNested, `"$undefined"`) || !strings.Contains(sNested, `"$date"`) || !strings.Contains(sNested, `"-Infinity"`) {
			t.Fatalf("streaming $.nested = %q, want nested $undefined, $date, and -Infinity wrappers", sNested)
		}

		var mRN, mWhen, mWhenPlus1 int64
		var mWhenDate, mUndef, mNaN, mInf, mNested string
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(_doc, '$.when'), JSON_EXTRACT(_doc, '$.when') + 1, JSON_EXTRACT(_doc, '$.when.$date'), JSON_EXTRACT(_doc, '$.undef'), JSON_EXTRACT(_doc, '$.nanv'), JSON_EXTRACT(_doc, '$.infv'), JSON_EXTRACT(_doc, '$.nested') FROM ar_bson_ext`).Scan(&mRN, &mWhen, &mWhenPlus1, &mWhenDate, &mUndef, &mNaN, &mInf, &mNested); err != nil {
			t.Fatalf("materialized ar_bson_ext: %v", err)
		}
		if mWhen != sWhen || mWhenPlus1 != sWhenPlus1 || mWhenDate != sWhenDate || mUndef != sUndef || mNaN != sNaN || mInf != sInf || mNested != sNested {
			t.Fatalf("streaming vs materialized BSON mismatch: when=(%d,%d) +1=(%d,%d) $date=(%q,%q) undef=(%q,%q) nan=(%q,%q) inf=(%q,%q) nested=(%q,%q)",
				sWhen, mWhen, sWhenPlus1, mWhenPlus1, sWhenDate, mWhenDate, sUndef, mUndef, sNaN, mNaN, sInf, mInf, sNested, mNested)
		}

		// 2. Mixed-format join (JSON left + BSON right):
		//    - Unqualified _doc must bind to JSON left (NOT BSON right), in both SELECT and UPDATE FROM WHERE.
		//    - Qualified BSON right r must support Extended JSON wrapper traversal ($.items[0].oid.$oid)
		//      and native binary leaves in both streaming lookup join and materialized join.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_mix_json_left",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_mix_json_left: %v", err)
		}
		leftCol, err := mgr.OpenCollection("ar_mix_json_left")
		if err != nil {
			t.Fatalf("OpenCollection ar_mix_json_left: %v", err)
		}
		if _, err := leftCol.Insert([]byte("l1"), []byte(`{"id":1,"fk":1,"side":"left_json","flag":"keep"}`)); err != nil {
			t.Fatalf("insert l1: %v", err)
		}
		if _, err := leftCol.Insert([]byte("l2"), []byte(`{"id":2,"fk":1,"side":"left_json","flag":"other"}`)); err != nil {
			t.Fatalf("insert l2: %v", err)
		}

		// Streaming lookup join.
		var lSide, rOidHex string
		var rBin []byte
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.side'), JSON_EXTRACT(r, '$.items[0].oid.$oid'), JSON_EXTRACT(r, '$.items[0].bin') FROM ar_mix_json_left AS l INNER JOIN ar_bson_ext AS r ON l.fk = r.id WHERE l.id = 1`).Scan(&lSide, &rOidHex, &rBin); err != nil {
			t.Fatalf("streaming mixed-format lookup join: %v", err)
		}
		if lSide != "left_json" || rOidHex != "65f1a2b3c4d5e6f708192a3b" || !bytes.Equal(rBin, wantBin) {
			t.Fatalf("streaming mixed-format lookup join got side=%q oid=%q bin=%x", lSide, rOidHex, rBin)
		}

		// Materialized join (window forces memTable join).
		var mSide, mOidHex string
		var mBin []byte
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY l.id), JSON_EXTRACT(_doc, '$.side'), JSON_EXTRACT(r, '$.items[0].oid.$oid'), JSON_EXTRACT(r, '$.items[0].bin') FROM ar_mix_json_left AS l INNER JOIN ar_bson_ext AS r ON l.fk = r.id WHERE l.id = 1`).Scan(&mRN, &mSide, &mOidHex, &mBin); err != nil {
			t.Fatalf("materialized mixed-format join: %v", err)
		}
		if mSide != "left_json" || mOidHex != "65f1a2b3c4d5e6f708192a3b" || !bytes.Equal(mBin, wantBin) {
			t.Fatalf("materialized mixed-format join got side=%q oid=%q bin=%x", mSide, mOidHex, mBin)
		}

		// Mixed-format joined UPDATE FROM WHERE using unqualified _doc must evaluate against JSON target, not BSON source.
		if _, err := db.Exec(`UPDATE ar_mix_json_left SET side = 'updated_left' FROM ar_bson_ext AS r WHERE ar_mix_json_left.fk = r.id AND JSON_EXTRACT(_doc, '$.flag') = 'keep'`); err != nil {
			t.Fatalf("mixed-format UPDATE FROM unqualified _doc: %v", err)
		}
		var updatedCnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar_mix_json_left WHERE side = 'updated_left'`).Scan(&updatedCnt); err != nil {
			t.Fatalf("count updated_left: %v", err)
		}
		if updatedCnt != 1 {
			t.Fatalf("mixed-format UPDATE FROM updated %d rows, want 1", updatedCnt)
		}

		// 3. Declared-column BSON table preserves native binary extraction across
		//    streaming, materialized (window), and transaction materialized plans.
		if _, err := db.Exec(`CREATE TABLE ar_bson_decl (id BIGINT) ENGINE = document WITH (document_format = 'bson')`); err != nil {
			t.Fatalf("CREATE TABLE ar_bson_decl: %v", err)
		}
		declCol, err := mgr.OpenCollection("ar_bson_decl")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_decl: %v", err)
		}
		if _, err := declCol.Insert([]byte("d1"), extRaw); err != nil {
			t.Fatalf("insert ar_bson_decl: %v", err)
		}
		var dStreamBin, dMatBin, dTxBin []byte
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.items[0].bin') FROM ar_bson_decl`).Scan(&dStreamBin); err != nil {
			t.Fatalf("declared BSON streaming bin: %v", err)
		}
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(_doc, '$.items[0].bin') FROM ar_bson_decl`).Scan(&mRN, &dMatBin); err != nil {
			t.Fatalf("declared BSON materialized bin: %v", err)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin declared BSON: %v", err)
		}
		if err := tx.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(_doc, '$.items[0].bin') FROM ar_bson_decl`).Scan(&mRN, &dTxBin); err != nil {
			_ = tx.Rollback()
			t.Fatalf("declared BSON tx materialized bin: %v", err)
		}
		_ = tx.Rollback()
		if !bytes.Equal(dStreamBin, wantBin) || !bytes.Equal(dMatBin, wantBin) || !bytes.Equal(dTxBin, wantBin) {
			t.Fatalf("declared BSON binary mismatch: stream=%x mat=%x tx=%x want=%x", dStreamBin, dMatBin, dTxBin, wantBin)
		}

		// 4. Retained raw BSON copies must be charged against MaxMemoryBytes in
		//    materialized SELECT and RETURNING loaders.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_budget",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_budget: %v", err)
		}
		bCol, err := mgr.OpenCollection("ar_bson_budget")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_budget: %v", err)
		}
		bigRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "pad", Value: bson.Binary{Subtype: 0x00, Data: bytes.Repeat([]byte("A"), 8192)}},
		})
		if err != nil {
			t.Fatalf("marshal bigRaw: %v", err)
		}
		if _, err := bCol.Insert([]byte("b1"), bigRaw); err != nil {
			t.Fatalf("insert bigRaw: %v", err)
		}
		tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(int64(len(bigRaw))+1024)) // smaller than raw BSON + ExtJSON + fields
		defer func() { _ = tightDB.Close() }()
		var dummy int64
		if err := tightDB.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id) FROM ar_bson_budget`).Scan(&dummy); err == nil {
			t.Fatalf("expected materialized BSON SELECT to fail under tight MaxMemoryBytes")
		}
		if err := tightDB.QueryRow(`UPDATE ar_bson_budget SET id = 2 WHERE _id = 'b1' RETURNING id`).Scan(&dummy); err == nil {
			t.Fatalf("expected BSON UPDATE RETURNING to fail under tight MaxMemoryBytes")
		}

		// 5. Exact uint64 (> MaxInt64) BSON Decimal128 values must decode as native
		//    uint64 in primary & joined JSON_EXTRACT while preserving $numberDecimal
		//    for explicit wrapper paths and fractional Decimal128 values.
		u64Dec, err := bson.ParseDecimal128("9223372036854775809")
		if err != nil {
			t.Fatalf("ParseDecimal128 u64: %v", err)
		}
		fracDec, err := bson.ParseDecimal128("12.34")
		if err != nil {
			t.Fatalf("ParseDecimal128 frac: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_u64",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_u64: %v", err)
		}
		u64Col, err := mgr.OpenCollection("ar_bson_u64")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_u64: %v", err)
		}
		u64Raw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "u64", Value: u64Dec},
			{Key: "frac", Value: fracDec},
			{Key: "items", Value: bson.A{bson.D{{Key: "bin", Value: bson.Binary{Subtype: 0x05, Data: wantBin}}}}},
			{Key: "tag", Value: "init"},
		})
		if err != nil {
			t.Fatalf("marshal u64Raw: %v", err)
		}
		if _, err := u64Col.Insert([]byte("u1"), u64Raw); err != nil {
			t.Fatalf("insert u1: %v", err)
		}
		var gotU64 uint64
		var gotU64Wrap, gotFrac string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.u64'), JSON_EXTRACT(_doc, '$.u64.$numberDecimal'), JSON_EXTRACT(_doc, '$.frac') FROM ar_bson_u64`).Scan(&gotU64, &gotU64Wrap, &gotFrac); err != nil {
			t.Fatalf("primary BSON u64 JSON_EXTRACT: %v", err)
		}
		if gotU64 != 9223372036854775809 || gotU64Wrap != "9223372036854775809" || !strings.Contains(gotFrac, `"$numberDecimal"`) {
			t.Fatalf("primary BSON u64 mismatch: u64=%d wrap=%q frac=%q", gotU64, gotU64Wrap, gotFrac)
		}
		var joinU64 uint64
		var joinU64Wrap, joinFrac string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(r, '$.u64'), JSON_EXTRACT(r, '$.u64.$numberDecimal'), JSON_EXTRACT(r, '$.frac') FROM ar_mix_json_left AS l INNER JOIN ar_bson_u64 AS r ON l.fk = r.id WHERE l.id = 1`).Scan(&joinU64, &joinU64Wrap, &joinFrac); err != nil {
			t.Fatalf("joined BSON u64 JSON_EXTRACT: %v", err)
		}
		if joinU64 != 9223372036854775809 || joinU64Wrap != "9223372036854775809" || !strings.Contains(joinFrac, `"$numberDecimal"`) {
			t.Fatalf("joined BSON u64 mismatch: u64=%d wrap=%q frac=%q", joinU64, joinU64Wrap, joinFrac)
		}

		// 6. Primary-key fast-path UPDATE ... FROM with BSON binary JSON_EXTRACT
		//    predicate must match native binary bytes identically to full-scan path.
		if _, err := db.Exec(`UPDATE ar_bson_u64 SET tag = 'pk_hit' FROM ar_mix_json_left AS l WHERE ar_bson_u64._id = 'u1' AND l.id = 1 AND JSON_EXTRACT(ar_bson_u64._doc, '$.items[0].bin') = $1`, wantBin); err != nil {
			t.Fatalf("PK fast-path UPDATE FROM BSON binary predicate: %v", err)
		}
		var gotTag string
		if err := db.QueryRow(`SELECT tag FROM ar_bson_u64 WHERE _id = 'u1'`).Scan(&gotTag); err != nil {
			t.Fatalf("SELECT tag after PK fast-path UPDATE: %v", err)
		}
		if gotTag != "pk_hit" {
			t.Fatalf("PK fast-path UPDATE FROM BSON binary predicate did not update row: got tag=%q, want pk_hit", gotTag)
		}

		// 7. Explicit table alias in DELETE/UPDATE RETURNING must register the
		//    raw BSON slot so JSON_EXTRACT(t._doc, '$.items[0].bin') returns
		//    native bytes identically to unqualified JSON_EXTRACT(_doc, ...).
		var delUnqualBin, delAliasBin []byte
		if err := db.QueryRow(`DELETE FROM ar_bson_u64 AS t WHERE _id = 'u1' RETURNING JSON_EXTRACT(_doc, '$.items[0].bin'), JSON_EXTRACT(t._doc, '$.items[0].bin')`).Scan(&delUnqualBin, &delAliasBin); err != nil {
			t.Fatalf("DELETE AS t RETURNING JSON_EXTRACT(t._doc, '$.items[0].bin'): %v", err)
		}
		if !bytes.Equal(delUnqualBin, wantBin) || !bytes.Equal(delAliasBin, wantBin) {
			t.Fatalf("DELETE AS t RETURNING binary mismatch: unqual=%x alias=%x want=%x", delUnqualBin, delAliasBin, wantBin)
		}

		// 8. Three-part nested _doc paths (payload.t._doc and l.r._doc) must NOT
		//    be rebound to table t's or join alias r's raw BSON slot.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_nested_doc",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_nested_doc: %v", err)
		}
		nestedCol, err := mgr.OpenCollection("ar_bson_nested_doc")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_nested_doc: %v", err)
		}
		nestedRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "n", Value: int64(1)},
			{Key: "x", Value: int64(10)},
			{Key: "_doc", Value: bson.D{{Key: "x", Value: int64(20)}}},
			{Key: "payload", Value: bson.D{{Key: "t", Value: bson.D{{Key: "_doc", Value: bson.D{{Key: "n", Value: int64(9)}}}}}}},
		})
		if err != nil {
			t.Fatalf("marshal nestedRaw: %v", err)
		}
		if _, err := nestedCol.Insert([]byte("n1"), nestedRaw); err != nil {
			t.Fatalf("insert n1: %v", err)
		}
		var gotNestedN, gotRN int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(payload.t._doc, '$.n'), ROW_NUMBER() OVER () FROM ar_bson_nested_doc AS t`).Scan(&gotNestedN, &gotRN); err != nil {
			t.Fatalf("window JSON_EXTRACT(payload.t._doc, '$.n'): %v", err)
		}
		if gotNestedN != 9 {
			t.Fatalf("JSON_EXTRACT(payload.t._doc, '$.n') = %d, want 9 (must not rebind to t._doc)", gotNestedN)
		}
		// Conflicting stored _doc field: qualified t._doc must read whole document
		// (x=10) in both streaming and window-forced materialized queries.
		var streamQualX, matQualX int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(t._doc, '$.x') FROM ar_bson_nested_doc AS t`).Scan(&streamQualX); err != nil {
			t.Fatalf("streaming JSON_EXTRACT(t._doc, '$.x'): %v", err)
		}
		if err := db.QueryRow(`SELECT JSON_EXTRACT(t._doc, '$.x'), ROW_NUMBER() OVER () FROM ar_bson_nested_doc AS t`).Scan(&matQualX, &gotRN); err != nil {
			t.Fatalf("materialized JSON_EXTRACT(t._doc, '$.x'): %v", err)
		}
		if streamQualX != 10 || matQualX != 10 {
			t.Fatalf("qualified t._doc $.x mismatch: stream=%d mat=%d want=10", streamQualX, matQualX)
		}

		// Join case: l.r._doc must read nested r._doc on l (x=77), NOT BSON source r (x=10),
		// in both materialized SELECT and UPDATE ... FROM.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_join_left_nested",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_join_left_nested: %v", err)
		}
		leftNestedCol, err := mgr.OpenCollection("ar_join_left_nested")
		if err != nil {
			t.Fatalf("OpenCollection ar_join_left_nested: %v", err)
		}
		if _, err := leftNestedCol.Insert([]byte("l1"), []byte(`{"id":1,"fk":1,"out":0,"r":{"_doc":{"x":77}}}`)); err != nil {
			t.Fatalf("insert l1: %v", err)
		}
		var joinNestedX int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(l.r._doc, '$.x'), ROW_NUMBER() OVER () FROM ar_join_left_nested AS l INNER JOIN ar_bson_nested_doc AS r ON l.fk = r.id`).Scan(&joinNestedX, &gotRN); err != nil {
			t.Fatalf("join window JSON_EXTRACT(l.r._doc, '$.x'): %v", err)
		}
		if joinNestedX != 77 {
			t.Fatalf("join JSON_EXTRACT(l.r._doc, '$.x') = %d, want 77", joinNestedX)
		}
		if _, err := db.Exec(`UPDATE ar_join_left_nested AS l SET out = JSON_EXTRACT(l.r._doc, '$.x') FROM ar_bson_nested_doc AS r WHERE l.fk = r.id AND JSON_EXTRACT(l.r._doc, '$.x') = 77`); err != nil {
			t.Fatalf("UPDATE FROM JSON_EXTRACT(l.r._doc, '$.x'): %v", err)
		}
		var gotOut int64
		if err := db.QueryRow(`SELECT out FROM ar_join_left_nested WHERE id = 1`).Scan(&gotOut); err != nil {
			t.Fatalf("SELECT out after UPDATE FROM: %v", err)
		}
		if gotOut != 77 {
			t.Fatalf("UPDATE FROM wrote out=%d, want 77", gotOut)
		}

		// 9. GROUP BY _doc on BSON must preserve native binary bytes and exact uint64
		//    Decimal128 values identically to ungrouped SELECT.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_grp",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_grp: %v", err)
		}
		grpCol, err := mgr.OpenCollection("ar_bson_grp")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_grp: %v", err)
		}
		grpRaw, err := bson.Marshal(bson.D{
			{Key: "status", Value: "active"},
			{Key: "bin", Value: bson.Binary{Subtype: 0x05, Data: wantBin}},
			{Key: "u64", Value: u64Dec},
		})
		if err != nil {
			t.Fatalf("marshal grpRaw: %v", err)
		}
		if _, err := grpCol.Insert([]byte("g1"), grpRaw); err != nil {
			t.Fatalf("insert g1: %v", err)
		}
		if _, err := grpCol.Insert([]byte("g2"), grpRaw); err != nil {
			t.Fatalf("insert g2: %v", err)
		}
		var grpBin []byte
		var grpU64 uint64
		var grpCnt int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.bin'), JSON_EXTRACT(_doc, '$.u64'), COUNT(*) FROM ar_bson_grp GROUP BY _doc`).Scan(&grpBin, &grpU64, &grpCnt); err != nil {
			t.Fatalf("GROUP BY _doc BSON native extraction: %v", err)
		}
		if !bytes.Equal(grpBin, wantBin) || grpU64 != 9223372036854775809 || grpCnt != 2 {
			t.Fatalf("GROUP BY _doc BSON mismatch: bin=%x u64=%d cnt=%d", grpBin, grpU64, grpCnt)
		}
		// Same GROUP BY _doc query inside an explicit transaction must also
		// resolve PrimaryRawBSONDocField to the raw BSON bytes (not NULL).
		txGrp, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin txGrp: %v", err)
		}
		var txGrpBin []byte
		var txGrpU64 uint64
		var txGrpCnt int64
		if err := txGrp.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.bin'), JSON_EXTRACT(_doc, '$.u64'), COUNT(*) FROM ar_bson_grp GROUP BY _doc`).Scan(&txGrpBin, &txGrpU64, &txGrpCnt); err != nil {
			_ = txGrp.Rollback()
			t.Fatalf("tx GROUP BY _doc BSON native extraction: %v", err)
		}
		_ = txGrp.Rollback()
		if !bytes.Equal(txGrpBin, wantBin) || txGrpU64 != 9223372036854775809 || txGrpCnt != 2 {
			t.Fatalf("tx GROUP BY _doc BSON mismatch: bin=%x u64=%d cnt=%d", txGrpBin, txGrpU64, txGrpCnt)
		}

		// 10. Scalar index pushdown on BSON must stay eligible for both independent
		//     indexed conjuncts alongside raw BSON JSON_EXTRACT and compatible
		//     simple BSON JSON_EXTRACT equality filters.
		if _, err := db.Exec(`CREATE INDEX idx_ar_bson_grp_status ON ar_bson_grp (status)`); err != nil {
			t.Fatalf("CREATE INDEX idx_ar_bson_grp_status: %v", err)
		}
		var eng, route, idxs, preds, notes string
		if err := db.QueryRow(`EXPLAIN SELECT COUNT(*) FROM ar_bson_grp WHERE status = 'active' AND JSON_EXTRACT(_doc, '$.bin') = $1`, wantBin).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
			t.Fatalf("EXPLAIN BSON indexed conjunct + raw JSON_EXTRACT: %v", err)
		}
		if !strings.Contains(idxs, "idx_ar_bson_grp_status") {
			t.Fatalf("expected index idx_ar_bson_grp_status for independent conjunct alongside raw BSON JSON_EXTRACT, got EXPLAIN route=%q idxs=%q preds=%q notes=%q", route, idxs, preds, notes)
		}
		if err := db.QueryRow(`EXPLAIN SELECT COUNT(*) FROM ar_bson_grp WHERE JSON_EXTRACT(_doc, '$.status') = 'active'`).Scan(&eng, &route, &idxs, &preds, &notes); err != nil {
			t.Fatalf("EXPLAIN BSON direct JSON_EXTRACT indexed equality: %v", err)
		}
		if !strings.Contains(idxs, "idx_ar_bson_grp_status") {
			t.Fatalf("expected index idx_ar_bson_grp_status for simple BSON JSON_EXTRACT equality, got EXPLAIN route=%q idxs=%q preds=%q notes=%q", route, idxs, preds, notes)
		}
		var cntConj, cntDirect int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar_bson_grp WHERE status = 'active' AND JSON_EXTRACT(_doc, '$.bin') = $1`, wantBin).Scan(&cntConj); err != nil {
			t.Fatalf("SELECT BSON indexed conjunct + raw JSON_EXTRACT: %v", err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar_bson_grp WHERE JSON_EXTRACT(_doc, '$.status') = 'active'`).Scan(&cntDirect); err != nil {
			t.Fatalf("SELECT BSON direct JSON_EXTRACT indexed equality: %v", err)
		}
		if cntConj != 2 || cntDirect != 2 {
			t.Fatalf("indexed BSON JSON_EXTRACT counts = (%d, %d), want (2, 2)", cntConj, cntDirect)
		}

		// 11. Trailing whitespace JSON_EXTRACT path ('$.name ') must NOT trim to
		//     an index on 'name' and drop matching rows with key "name ".
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_ws_key",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_ws_key: %v", err)
		}
		wsCol, err := mgr.OpenCollection("ar_bson_ws_key")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_ws_key: %v", err)
		}
		wsRaw, err := bson.Marshal(bson.D{
			{Key: "name", Value: "plain"},
			{Key: "name ", Value: "spaced"},
		})
		if err != nil {
			t.Fatalf("marshal wsRaw: %v", err)
		}
		if _, err := wsCol.Insert([]byte("w1"), wsRaw); err != nil {
			t.Fatalf("insert w1: %v", err)
		}
		if _, err := db.Exec(`CREATE INDEX idx_ar_bson_ws_name ON ar_bson_ws_key (name)`); err != nil {
			t.Fatalf("CREATE INDEX idx_ar_bson_ws_name: %v", err)
		}
		var wsCnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM ar_bson_ws_key WHERE JSON_EXTRACT(_doc, '$.name ') = 'spaced'`).Scan(&wsCnt); err != nil {
			t.Fatalf("SELECT trailing-whitespace JSON_EXTRACT with index: %v", err)
		}
		if wsCnt != 1 {
			t.Fatalf("trailing-whitespace JSON_EXTRACT count = %d, want 1", wsCnt)
		}

		// 12. Document-backed opaque JSON strings must never be reparsed as objects
		//     across mixed star subqueries, CTE/derived column lists, LATERAL joins,
		//     DELETE ... USING predicates, and GROUP BY dotted quoted keys.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_opaque_docs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_opaque_docs: %v", err)
		}
		opCol, err := mgr.OpenCollection("ar_opaque_docs")
		if err != nil {
			t.Fatalf("OpenCollection ar_opaque_docs: %v", err)
		}
		if _, err := opCol.Insert([]byte("o1"), []byte(`{"id":1,"a":"{\"b\":1,\"b.c\":1,\"x\":7}"}`)); err != nil {
			t.Fatalf("insert o1: %v", err)
		}
		if _, err := opCol.Insert([]byte("o2"), []byte(`{"id":2,"a":{"b":1,"b.c":1,"x":7}}`)); err != nil {
			t.Fatalf("insert o2: %v", err)
		}
		checkOpaquePair := func(label, q string) {
			t.Helper()
			rows, err := db.Query(q)
			if err != nil {
				t.Fatalf("%s: %v", label, err)
			}
			defer func() { _ = rows.Close() }()
			got := map[int]stdsql.NullInt64{}
			for rows.Next() {
				var id int
				var v stdsql.NullInt64
				if err := rows.Scan(&id, &v); err != nil {
					t.Fatalf("%s scan: %v", label, err)
				}
				got[id] = v
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("%s rows.Err: %v", label, err)
			}
			if len(got) != 2 || got[1].Valid || !got[2].Valid || got[2].Int64 != 1 {
				t.Fatalf("%s got %+v, want {1:NULL, 2:1}", label, got)
			}
		}
		checkOpaquePair("mixed_star_subquery", `SELECT s.id, s.payload.b FROM (SELECT *, id, a AS payload FROM ar_opaque_docs) AS s ORDER BY s.id`)
		checkOpaquePair("cte_col_list", `WITH s(id, payload) AS (SELECT id, a FROM ar_opaque_docs) SELECT s.id, s.payload.b FROM s ORDER BY s.id`)
		checkOpaquePair("derived_col_list", `SELECT s.id, s.payload.b FROM (SELECT id, a FROM ar_opaque_docs) AS s(id, payload) ORDER BY s.id`)
		checkOpaquePair("lateral_join", `SELECT l.id, lat.s.b FROM ar_opaque_docs AS l CROSS JOIN LATERAL (SELECT a AS s FROM ar_opaque_docs AS r WHERE r.id = l.id) AS lat ORDER BY l.id`)
		checkOpaquePair("group_by_quoted_dot", `SELECT MIN(id), a."b.c" FROM ar_opaque_docs GROUP BY a ORDER BY MIN(id)`)

		if _, err := db.Exec(`CREATE TABLE ar_opaque_del_target (id INT PRIMARY KEY)`); err != nil {
			t.Fatalf("CREATE ar_opaque_del_target: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar_opaque_del_target (id) VALUES (1), (2)`); err != nil {
			t.Fatalf("INSERT ar_opaque_del_target: %v", err)
		}
		if _, err := db.Exec(`DELETE FROM ar_opaque_del_target USING ar_opaque_docs AS u WHERE ar_opaque_del_target.id = u.id AND u.a.x = 7`); err != nil {
			t.Fatalf("DELETE USING opaque string: %v", err)
		}
		var remDelID int
		if err := db.QueryRow(`SELECT id FROM ar_opaque_del_target`).Scan(&remDelID); err != nil {
			t.Fatalf("SELECT remaining ar_opaque_del_target: %v", err)
		}
		if remDelID != 1 {
			t.Fatalf("DELETE USING left id=%d, want 1 (opaque string row must not match u.a.x = 7)", remDelID)
		}

		// 13. Materialized window-forced GROUP BY _doc on BSON must preserve
		//     native binary bytes and exact uint64 Decimal128 identically to
		//     the streaming GROUP BY _doc path.
		var winGrpBin []byte
		var winGrpU64 uint64
		var winGrpRN int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.bin'), JSON_EXTRACT(_doc, '$.u64'), ROW_NUMBER() OVER () FROM ar_bson_grp GROUP BY _doc`).Scan(&winGrpBin, &winGrpU64, &winGrpRN); err != nil {
			t.Fatalf("window GROUP BY _doc BSON native extraction: %v", err)
		}
		if !bytes.Equal(winGrpBin, wantBin) || winGrpU64 != 9223372036854775809 || winGrpRN != 1 {
			t.Fatalf("window GROUP BY _doc BSON mismatch: bin=%x u64=%d rn=%d", winGrpBin, winGrpU64, winGrpRN)
		}

		// 14. UNNEST(items) AS _doc on a BSON collection with GROUP BY _doc must
		//     extract from the unnested element, NOT the outer BSON row.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_unnest_grp",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_unnest_grp: %v", err)
		}
		ugCol, err := mgr.OpenCollection("ar_bson_unnest_grp")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_unnest_grp: %v", err)
		}
		ugRaw, err := bson.Marshal(bson.D{
			{Key: "v", Value: int64(100)},
			{Key: "items", Value: bson.A{bson.D{{Key: "v", Value: int64(1)}}}},
		})
		if err != nil {
			t.Fatalf("marshal ugRaw: %v", err)
		}
		if _, err := ugCol.Insert([]byte("ug1"), ugRaw); err != nil {
			t.Fatalf("insert ug1: %v", err)
		}
		var unnestV, unnestCnt int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.v'), COUNT(*) FROM ar_bson_unnest_grp, UNNEST(items) AS _doc GROUP BY _doc`).Scan(&unnestV, &unnestCnt); err != nil {
			t.Fatalf("UNNEST AS _doc GROUP BY _doc: %v", err)
		}
		if unnestV != 1 || unnestCnt != 1 {
			t.Fatalf("UNNEST AS _doc GROUP BY _doc = (v=%d, cnt=%d), want (1, 1)", unnestV, unnestCnt)
		}

		// 15. Lookup join JSON_EXTRACT(r._doc, '$.x') on BSON with conflicting
		//     stored _doc field ({x: 10, _doc: {x: 20}}) must match between
		//     streaming and window-forced materialized execution (both return 10).
		var streamJoinRDocX, matJoinRDocX int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(r._doc, '$.x') FROM ar_join_left_nested AS l INNER JOIN ar_bson_nested_doc AS r ON l.fk = r.id`).Scan(&streamJoinRDocX); err != nil {
			t.Fatalf("streaming join JSON_EXTRACT(r._doc, '$.x'): %v", err)
		}
		if err := db.QueryRow(`SELECT JSON_EXTRACT(r._doc, '$.x'), ROW_NUMBER() OVER () FROM ar_join_left_nested AS l INNER JOIN ar_bson_nested_doc AS r ON l.fk = r.id`).Scan(&matJoinRDocX, &gotRN); err != nil {
			t.Fatalf("materialized join JSON_EXTRACT(r._doc, '$.x'): %v", err)
		}
		if streamJoinRDocX != 10 || matJoinRDocX != 10 {
			t.Fatalf("join JSON_EXTRACT(r._doc, '$.x') mismatch: stream=%d mat=%d want=10", streamJoinRDocX, matJoinRDocX)
		}

		// 16. Mixed-format materialized join where left alias matches right table's
		//     physical name must keep JSON_EXTRACT(ar_bson_nested_doc, '$.x') bound
		//     to the left JSON row (77), not the right BSON row (10).
		var leftAliasX int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(ar_bson_nested_doc, '$.out'), ROW_NUMBER() OVER () FROM ar_join_left_nested AS ar_bson_nested_doc INNER JOIN ar_bson_nested_doc AS r ON ar_bson_nested_doc.fk = r.id`).Scan(&leftAliasX, &gotRN); err != nil {
			t.Fatalf("left-alias colliding with right BSON table name: %v", err)
		}
		if leftAliasX != 77 {
			t.Fatalf("left-alias JSON_EXTRACT got %d, want 77", leftAliasX)
		}

		// 17. Joining a derived table with a real _doc column against a BSON
		//     collection must preserve the left _doc column for unqualified
		//     JSON_EXTRACT(_doc, '$.arr[0]') (returns 7, not right's 1).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_rhs_arr",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_rhs_arr: %v", err)
		}
		rhsArrCol, err := mgr.OpenCollection("ar_bson_rhs_arr")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_rhs_arr: %v", err)
		}
		rhsArrRaw, err := bson.Marshal(bson.D{{Key: "arr", Value: bson.A{int64(1)}}})
		if err != nil {
			t.Fatalf("marshal rhsArrRaw: %v", err)
		}
		if _, err := rhsArrCol.Insert([]byte("a1"), rhsArrRaw); err != nil {
			t.Fatalf("insert a1: %v", err)
		}
		var derivedDocArr0 int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.arr[0]') FROM (SELECT CAST('{"arr":[7]}' AS JSONB) AS _doc) AS l CROSS JOIN ar_bson_rhs_arr AS r`).Scan(&derivedDocArr0); err != nil {
			t.Fatalf("derived _doc CROSS JOIN BSON: %v", err)
		}
		if derivedDocArr0 != 7 {
			t.Fatalf("derived _doc CROSS JOIN BSON = %d, want 7", derivedDocArr0)
		}

		// 18. UNNEST alias _doc with SELECT alias in GROUP BY _doc must also stay
		//     bound to the unnested element rather than the primary BSON document.
		var aliasDocJSON string
		var aliasUnnestV int64
		if err := db.QueryRow(`SELECT _doc AS d, JSON_EXTRACT(d, '$.v') FROM ar_bson_unnest_grp CROSS JOIN UNNEST(items) AS _doc GROUP BY _doc`).Scan(&aliasDocJSON, &aliasUnnestV); err != nil {
			t.Fatalf("UNNEST AS _doc SELECT alias GROUP BY _doc: %v", err)
		}
		if aliasUnnestV != 1 {
			t.Fatalf("UNNEST AS _doc SELECT alias = (d=%q, v=%d), want v=1", aliasDocJSON, aliasUnnestV)
		}

		// 19. Qualified schemaless dotted identifier t."a.b" must resolve the same
		//     nested path in native and window-forced materialized execution on a
		//     nested-only schemaless collection, while a declared "a.b" column
		//     resolves the literal "a.b" value on both paths.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_schemaless_qual_dot",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_schemaless_qual_dot: %v", err)
		}
		sqdCol, err := mgr.OpenCollection("ar_schemaless_qual_dot")
		if err != nil {
			t.Fatalf("OpenCollection ar_schemaless_qual_dot: %v", err)
		}
		if _, err := sqdCol.Insert([]byte("s1"), []byte(`{"id":1,"a":{"b":7}}`)); err != nil {
			t.Fatalf("insert s1: %v", err)
		}
		checkQualDotVal := func(label, q string, want int64) {
			t.Helper()
			var id, val int64
			if err := db.QueryRow(q).Scan(&id, &val); err != nil {
				t.Fatalf("%s: %v", label, err)
			}
			if val != want {
				t.Fatalf("%s got %d, want %d", label, val, want)
			}
		}
		checkQualDotVal("native qualified t.\"a.b\"", `SELECT t.id, t."a.b" FROM ar_schemaless_qual_dot AS t`, 7)
		checkQualDotVal("materialized qualified t.\"a.b\"", `SELECT id, ab FROM (SELECT t.id AS id, t."a.b" AS ab, ROW_NUMBER() OVER (ORDER BY t.id) AS rn FROM ar_schemaless_qual_dot AS t) sub`, 7)
		checkQualDotVal("native public.t.\"a.b\"", `SELECT public.ar_schemaless_qual_dot.id, public.ar_schemaless_qual_dot."a.b" FROM ar_schemaless_qual_dot`, 7)
		checkQualDotVal("materialized public.t.\"a.b\"", `SELECT id, ab FROM (SELECT public.ar_schemaless_qual_dot.id AS id, public.ar_schemaless_qual_dot."a.b" AS ab, ROW_NUMBER() OVER (ORDER BY public.ar_schemaless_qual_dot.id) AS rn FROM ar_schemaless_qual_dot) sub`, 7)

		declDotCols := []string{"id", "a.b"}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_declared_qual_dot",
			Options: collections.CollectionOptions{
				DocumentFormat:  collections.DocumentFormatJSON,
				DeclaredColumns: &declDotCols,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_declared_qual_dot: %v", err)
		}
		dqdCol, err := mgr.OpenCollection("ar_declared_qual_dot")
		if err != nil {
			t.Fatalf("OpenCollection ar_declared_qual_dot: %v", err)
		}
		if _, err := dqdCol.Insert([]byte("d1"), []byte(`{"id":2,"a":{"b":11},"a.b":99}`)); err != nil {
			t.Fatalf("insert d1: %v", err)
		}
		checkQualDotVal("native declared t.\"a.b\"", `SELECT t.id, t."a.b" FROM ar_declared_qual_dot AS t`, 99)
		checkQualDotVal("materialized declared t.\"a.b\"", `SELECT id, ab FROM (SELECT t.id AS id, t."a.b" AS ab, ROW_NUMBER() OVER (ORDER BY t.id) AS rn FROM ar_declared_qual_dot AS t) sub`, 99)

		// 20. Schema-qualified foreign _doc on BSON with conflicting stored _doc
		//     and projected non-BSON lookup join JSON_EXTRACT(r._doc, '$.name').
		var qualForeignBSONX int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(public.ar_bson_nested_doc._doc, '$.x') FROM ar_join_left_nested AS l INNER JOIN ar_bson_nested_doc ON l.fk = ar_bson_nested_doc.id`).Scan(&qualForeignBSONX); err != nil {
			t.Fatalf("schema-qualified foreign BSON _doc: %v", err)
		}
		if qualForeignBSONX != 10 {
			t.Fatalf("schema-qualified foreign BSON _doc = %d, want 10", qualForeignBSONX)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_json_rhs_proj",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_json_rhs_proj: %v", err)
		}
		jRhsCol, err := mgr.OpenCollection("ar_json_rhs_proj")
		if err != nil {
			t.Fatalf("OpenCollection ar_json_rhs_proj: %v", err)
		}
		if _, err := jRhsCol.Insert([]byte("jr1"), []byte(`{"id":1,"name":"alice"}`)); err != nil {
			t.Fatalf("insert jr1: %v", err)
		}
		var rhsName string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(r._doc, '$.name') FROM ar_join_left_nested AS l INNER JOIN ar_json_rhs_proj AS r ON l.fk = r.id`).Scan(&rhsName); err != nil {
			t.Fatalf("non-BSON lookup JSON_EXTRACT(r._doc, '$.name'): %v", err)
		}
		if rhsName != "alice" {
			t.Fatalf("non-BSON lookup JSON_EXTRACT(r._doc, '$.name') = %q, want alice", rhsName)
		}

		// 21. Grouped arrow-target identifier must traverse identifier suffixes
		//     strictly without reparsing JSON text strings before applying ->>.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_grp_strict_arrow",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_grp_strict_arrow: %v", err)
		}
		gsaCol, err := mgr.OpenCollection("ar_grp_strict_arrow")
		if err != nil {
			t.Fatalf("OpenCollection ar_grp_strict_arrow: %v", err)
		}
		if _, err := gsaCol.Insert([]byte("g1"), []byte(`{"payload":{"a":"{\"b\":{\"x\":7}}"}}`)); err != nil {
			t.Fatalf("insert g1: %v", err)
		}
		var strictArrowVal stdsql.NullString
		var strictArrowCnt int64
		if err := db.QueryRow(`SELECT payload.a.b->>'x', COUNT(*) FROM ar_grp_strict_arrow GROUP BY payload`).Scan(&strictArrowVal, &strictArrowCnt); err != nil {
			t.Fatalf("grouped payload.a.b->>'x': %v", err)
		}
		if strictArrowVal.Valid || strictArrowCnt != 1 {
			t.Fatalf("grouped payload.a.b->>'x' = (%v, %d), want (NULL, 1)", strictArrowVal, strictArrowCnt)
		}
		var aliasStrictVal stdsql.NullString
		var aliasStrictCnt int64
		var aliasPayload string
		if err := db.QueryRow(`SELECT payload AS p, p.a.b->>'x', COUNT(*) FROM ar_grp_strict_arrow GROUP BY payload`).Scan(&aliasPayload, &aliasStrictVal, &aliasStrictCnt); err != nil {
			t.Fatalf("grouped alias p.a.b->>'x': %v", err)
		}
		if aliasStrictVal.Valid || aliasStrictCnt != 1 {
			t.Fatalf("grouped alias p.a.b->>'x' = (%v, %d), want (NULL, 1)", aliasStrictVal, aliasStrictCnt)
		}

		// 22. BSON Extended JSON wrapper path ($.oid.$oid) must not prefilter via
		//     a physical scalar index on oid.$oid during filtered vector search
		//     (for both = and IN), while independent indexed conjuncts still work.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_oid_vec_filter",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
			Indexes: []collections.IndexDefinition{
				{
					Name:       "idx_oid_wrapper",
					ValueType:  collections.IndexValueBSONOrderedV2,
					Components: []collections.IndexComponent{{Field: "oid.$oid", Direction: 1}},
				},
				{
					Name:       "idx_tag",
					ValueType:  collections.IndexValueBSONOrderedV2,
					Components: []collections.IndexComponent{{Field: "tag", Direction: 1}},
				},
			},
			VectorIndexes: []collections.VectorIndexDefinition{
				{Name: "idx_vec", Field: "vec", Dimensions: 2, Metric: collections.VectorMetricL2},
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_oid_vec_filter: %v", err)
		}
		bvCol, err := mgr.OpenCollection("ar_bson_oid_vec_filter")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_oid_vec_filter: %v", err)
		}
		bvOID := bson.NewObjectID()
		bvOIDHex := bvOID.Hex()
		bvRaw, err := bson.Marshal(bson.D{
			{Key: "tag", Value: "hot"},
			{Key: "oid", Value: bvOID},
			{Key: "vec", Value: bson.A{float64(1), float64(0)}},
		})
		if err != nil {
			t.Fatalf("marshal bvRaw: %v", err)
		}
		if _, err := bvCol.Insert([]byte("bv1"), bvRaw); err != nil {
			t.Fatalf("insert bv1: %v", err)
		}
		for _, tc := range []struct {
			name   string
			filter *query.Expr
		}{
			{
				name: "eq",
				filter: query.And(
					query.Eq(query.Field("tag"), query.Lit(query.StringValue("hot"))),
					query.Eq(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.oid.$oid"))), query.Lit(query.StringValue(bvOIDHex))),
				),
			},
			{
				name: "in",
				filter: query.And(
					query.Eq(query.Field("tag"), query.Lit(query.StringValue("hot"))),
					query.In(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.oid.$oid"))), query.StringValue(bvOIDHex), query.StringValue("000000000000000000000000")),
				),
			},
		} {
			cp, err := query.Compile(bvCol, mgr, query.QueryPlan{
				CollectionName: "ar_bson_oid_vec_filter",
				Filter:         tc.filter,
				VectorSearch: &query.VectorSearchSpec{
					IndexName: "idx_vec",
					Query:     []float32{1, 0},
					TopK:      5,
				},
				PostProject: []query.NamedExpr{{Name: "tag", Expr: query.Field("tag")}},
			}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
			if err != nil {
				t.Fatalf("filtered vector search %s compile: %v", tc.name, err)
			}
			res, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("filtered vector search %s exec: %v", tc.name, err)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].AsString() != "hot" {
				t.Fatalf("filtered vector search %s rows=%+v, want 1 row with tag=hot", tc.name, res.Rows)
			}
		}
	})

	t.Run("23_dotted_unnest_alias_projection_and_join_on_collision", func(t *testing.T) {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ar_dotted_unnest_t"}); err != nil {
			t.Fatalf("CreateCollection ar_dotted_unnest_t: %v", err)
		}
		col, err := mgr.OpenCollection("ar_dotted_unnest_t")
		if err != nil {
			t.Fatalf("OpenCollection ar_dotted_unnest_t: %v", err)
		}
		if _, err := col.Insert([]byte("d1"), []byte(`{"id":1,"a":{"b":{"c":42,"id":7}},"items":[100]}`)); err != nil {
			t.Fatalf("insert d1: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ar_dotted_unnest_r"}); err != nil {
			t.Fatalf("CreateCollection ar_dotted_unnest_r: %v", err)
		}
		rCol, err := mgr.OpenCollection("ar_dotted_unnest_r")
		if err != nil {
			t.Fatalf("OpenCollection ar_dotted_unnest_r: %v", err)
		}
		if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":7,"label":"hit"}`)); err != nil {
			t.Fatalf("insert r1: %v", err)
		}
		// Projection collision: UNNEST alias "a.b" must not shadow t.a.b.c
		rows, err := db.Query(`SELECT t.a.b.c, "a.b" FROM ar_dotted_unnest_t t CROSS JOIN UNNEST(t.items) AS "a.b"`)
		if err != nil {
			t.Fatalf("dotted unnest alias projection query: %v", err)
		}
		defer rows.Close()
		var gotC, gotElem int64
		if !rows.Next() {
			t.Fatalf("expected 1 row for dotted unnest alias projection")
		}
		if err := rows.Scan(&gotC, &gotElem); err != nil {
			t.Fatalf("scan dotted unnest alias projection: %v", err)
		}
		if gotC != 42 || gotElem != 100 {
			t.Fatalf("dotted unnest alias projection got (%d, %d), want (42, 100)", gotC, gotElem)
		}

		// JOIN ON collision: t.a.b.id = r.id with UNNEST alias "a.b" must route
		// to extended join executor instead of colliding in CompileSelect.
		jRows, err := db.Query(`SELECT r.label, "a.b" FROM ar_dotted_unnest_t t CROSS JOIN UNNEST(t.items) AS "a.b" JOIN ar_dotted_unnest_r r ON t.a.b.id = r.id`)
		if err != nil {
			t.Fatalf("dotted unnest alias join query: %v", err)
		}
		defer jRows.Close()
		var gotLabel string
		var gotJElem int64
		if !jRows.Next() {
			t.Fatalf("expected 1 row for dotted unnest alias join")
		}
		if err := jRows.Scan(&gotLabel, &gotJElem); err != nil {
			t.Fatalf("scan dotted unnest alias join: %v", err)
		}
		if gotLabel != "hit" || gotJElem != 100 {
			t.Fatalf("dotted unnest alias join got (%q, %d), want (hit, 100)", gotLabel, gotJElem)
		}
	})

	t.Run("24_extended_unnest_quoted_literal_vs_nested_and_undeclared_doc_array", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ar_unnest_decl (id BIGINT PRIMARY KEY, payload TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE ar_unnest_decl: %v", err)
		}
		col, err := mgr.OpenCollection("ar_unnest_decl")
		if err != nil {
			t.Fatalf("OpenCollection ar_unnest_decl: %v", err)
		}
		if _, err := col.Insert([]byte("u1"), []byte(`{"id":1,"payload":"ok","a.b":["lit"],"a":{"b":["nest"]},"extra":[9,10]}`)); err != nil {
			t.Fatalf("insert u1: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ar_unnest_decl_r"}); err != nil {
			t.Fatalf("CreateCollection ar_unnest_decl_r: %v", err)
		}
		rCol, err := mgr.OpenCollection("ar_unnest_decl_r")
		if err != nil {
			t.Fatalf("OpenCollection ar_unnest_decl_r: %v", err)
		}
		if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":1}`)); err != nil {
			t.Fatalf("insert r1: %v", err)
		}
		// Force extended executor via CTE on r + JOIN so applyMemUnnest &
		// resolveUnnestIdentParts run directly against declared-column table t.
		// 1. Quoted literal t."a.b" must return "lit", NOT "nest".
		var gotLit string
		if err := db.QueryRow(`WITH r AS (SELECT id FROM ar_unnest_decl_r) SELECT e FROM ar_unnest_decl t JOIN r ON t.id = r.id CROSS JOIN UNNEST(t."a.b") AS e`).Scan(&gotLit); err != nil {
			t.Fatalf("extended UNNEST t.\"a.b\": %v", err)
		}
		if gotLit != "lit" {
			t.Fatalf("extended UNNEST t.\"a.b\" got %q, want %q", gotLit, "lit")
		}
		// 2. Nested t.a.b must return "nest".
		var gotNest string
		if err := db.QueryRow(`WITH r AS (SELECT id FROM ar_unnest_decl_r) SELECT e FROM ar_unnest_decl t JOIN r ON t.id = r.id CROSS JOIN UNNEST(t.a.b) AS e`).Scan(&gotNest); err != nil {
			t.Fatalf("extended UNNEST t.a.b: %v", err)
		}
		if gotNest != "nest" {
			t.Fatalf("extended UNNEST t.a.b got %q, want %q", gotNest, "nest")
		}
		// 3. Undeclared array field `extra` on declared-column table must decode synthetic raw doc JSON.
		rows, err := db.Query(`WITH r AS (SELECT id FROM ar_unnest_decl_r) SELECT e FROM ar_unnest_decl t JOIN r ON t.id = r.id CROSS JOIN UNNEST(t.extra) AS e ORDER BY e`)
		if err != nil {
			t.Fatalf("extended UNNEST undeclared t.extra: %v", err)
		}
		defer rows.Close()
		var gotExtra []int64
		for rows.Next() {
			var v int64
			if err := rows.Scan(&v); err != nil {
				t.Fatalf("scan extra: %v", err)
			}
			gotExtra = append(gotExtra, v)
		}
		if len(gotExtra) != 2 || gotExtra[0] != 9 || gotExtra[1] != 10 {
			t.Fatalf("extended UNNEST undeclared t.extra got %v, want [9 10]", gotExtra)
		}
	})

	t.Run("25_ctas_unnest_source_qual_types_preserves_dot_boundary", func(t *testing.T) {
		if _, err := db.Exec(`CREATE TABLE ar_ctas_dot_src (id BIGINT PRIMARY KEY, raw_arr BYTEA[], a JSONB)`); err != nil {
			t.Fatalf("CREATE TABLE ar_ctas_dot_src: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar_ctas_dot_src (id, raw_arr, a) VALUES (1, ARRAY[E'\\xdead'::bytea], '{"b":[11,22]}'::jsonb)`); err != nil {
			t.Fatalf("insert ar_ctas_dot_src: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ar_ctas_dot_dst AS WITH s AS (SELECT raw_arr AS "a.b", a FROM ar_ctas_dot_src) SELECT e AS elem FROM s CROSS JOIN UNNEST(s.a.b) AS e`); err != nil {
			t.Fatalf("CREATE TABLE AS UNNEST(s.a.b): %v", err)
		}
		dstCol, err := mgr.OpenCollection("ar_ctas_dot_dst")
		if err != nil {
			t.Fatalf("OpenCollection ar_ctas_dot_dst: %v", err)
		}
		meta := dstCol.Meta()
		if meta.Options.DocumentFormat == collections.DocumentFormatBSON {
			t.Fatalf("UNNEST(s.a.b) mistakenly inferred BSON format from s.\"a.b\" BYTEA[] column")
		}
		if meta.Options.RowSchema != nil {
			for _, f := range meta.Options.RowSchema.Columns {
				if f.Name == "elem" && strings.EqualFold(string(f.Type), "bytea") {
					t.Fatalf("UNNEST(s.a.b) mistakenly inferred BYTEA from s.\"a.b\" column: %+v", f)
				}
			}
		}
	})

	t.Run("26_json_extract_full_path_join_alias_collision_and_qualified_doc_parity", func(t *testing.T) {
		// 1. Full projected JSON_EXTRACT path colliding with dotted join alias "payload.child".
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ar_je_col_l"}); err != nil {
			t.Fatalf("CreateCollection ar_je_col_l: %v", err)
		}
		lCol, err := mgr.OpenCollection("ar_je_col_l")
		if err != nil {
			t.Fatalf("OpenCollection ar_je_col_l: %v", err)
		}
		if _, err := lCol.Insert([]byte("l1"), []byte(`{"id":1,"payload":{"child":{"x":"from_primary"}}}`)); err != nil {
			t.Fatalf("insert l1: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ar_je_col_r"}); err != nil {
			t.Fatalf("CreateCollection ar_je_col_r: %v", err)
		}
		rCol, err := mgr.OpenCollection("ar_je_col_r")
		if err != nil {
			t.Fatalf("OpenCollection ar_je_col_r: %v", err)
		}
		if _, err := rCol.Insert([]byte("r1"), []byte(`{"id":1,"x":"from_joined"}`)); err != nil {
			t.Fatalf("insert r1: %v", err)
		}
		var gotX string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(l.payload, '$.child.x') FROM ar_je_col_l l JOIN ar_je_col_r "payload.child" ON l.id = "payload.child".id`).Scan(&gotX); err != nil {
			t.Fatalf("JSON_EXTRACT full path join alias collision: %v", err)
		}
		if gotX != "from_primary" {
			t.Fatalf("JSON_EXTRACT(l.payload, '$.child.x') got %q, want %q", gotX, "from_primary")
		}

		// 2. Qualified _doc arrow and JSON_EXTRACT parity across native and
		//    window-forced materialized paths for both JSON and BSON lookups
		//    with conflicting top-level x=10 and stored _doc.x=20.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "ar_qdoc_json_r"}); err != nil {
			t.Fatalf("CreateCollection ar_qdoc_json_r: %v", err)
		}
		jrCol, err := mgr.OpenCollection("ar_qdoc_json_r")
		if err != nil {
			t.Fatalf("OpenCollection ar_qdoc_json_r: %v", err)
		}
		if _, err := jrCol.Insert([]byte("j1"), []byte(`{"id":1,"x":10,"_doc":{"x":20}}`)); err != nil {
			t.Fatalf("insert j1: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_qdoc_bson_r",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_qdoc_bson_r: %v", err)
		}
		brCol, err := mgr.OpenCollection("ar_qdoc_bson_r")
		if err != nil {
			t.Fatalf("OpenCollection ar_qdoc_bson_r: %v", err)
		}
		bRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "x", Value: int64(10)},
			{Key: "_doc", Value: bson.D{{Key: "x", Value: int64(20)}}},
		})
		if err != nil {
			t.Fatalf("marshal bRaw: %v", err)
		}
		if _, err := brCol.Insert([]byte("b1"), bRaw); err != nil {
			t.Fatalf("insert b1: %v", err)
		}

		for _, tblName := range []string{"ar_qdoc_json_r", "ar_qdoc_bson_r"} {
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{"native_arrow_join", fmt.Sprintf(`SELECT r._doc->>'x' FROM ar_je_col_l l JOIN %s r ON l.id = r.id`, tblName)},
				{"window_arrow_join", fmt.Sprintf(`SELECT r._doc->>'x', ROW_NUMBER() OVER () FROM ar_je_col_l l JOIN %s r ON l.id = r.id`, tblName)},
				{"native_extract_join", fmt.Sprintf(`SELECT JSON_EXTRACT(r._doc, '$.x') FROM ar_je_col_l l JOIN %s r ON l.id = r.id`, tblName)},
				{"window_extract_join", fmt.Sprintf(`SELECT JSON_EXTRACT(r._doc, '$.x'), ROW_NUMBER() OVER () FROM ar_je_col_l l JOIN %s r ON l.id = r.id`, tblName)},
				{"native_arrow_primary", fmt.Sprintf(`SELECT p._doc->>'x' FROM %s p`, tblName)},
				{"window_arrow_primary", fmt.Sprintf(`SELECT p._doc->>'x', ROW_NUMBER() OVER () FROM %s p`, tblName)},
			} {
				var v string
				var rn int64
				var qErr error
				if strings.HasPrefix(tc.name, "window_") {
					qErr = db.QueryRow(tc.sql).Scan(&v, &rn)
				} else {
					qErr = db.QueryRow(tc.sql).Scan(&v)
				}
				if qErr != nil {
					t.Fatalf("%s/%s: %v", tblName, tc.name, qErr)
				}
				if v != "10" {
					t.Fatalf("%s/%s got %q, want %q (whole-doc x, not stored _doc.x)", tblName, tc.name, v, "10")
				}
			}
		}

		// 3. Derived table with a real `_doc` column (no synthetic doc slot)
		//    must keep ordinary column binding (returning 20).
		var dArrow, dExtract string
		if err := db.QueryRow(`WITH d AS (SELECT '{"x":20}'::jsonb AS _doc) SELECT d._doc->>'x', JSON_EXTRACT(d._doc, '$.x') FROM d`).Scan(&dArrow, &dExtract); err != nil {
			t.Fatalf("derived real _doc query: %v", err)
		}
		if dArrow != "20" || dExtract != "20" {
			t.Fatalf("derived real _doc got (%q, %q), want (20, 20)", dArrow, dExtract)
		}

		// 4. Materialized GROUP BY t._doc on a BSON collection whose rows have
		//    equal stored `_doc` fields (`{"x":20}`) and different top-level `x`
		//    values (`10` vs `30`) must keep JSON_EXTRACT(t._doc, '$.x') bound to
		//    the grouped stored `_doc` key (20), NOT the first row's whole doc.
		bRaw2, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(2)},
			{Key: "x", Value: int64(30)},
			{Key: "_doc", Value: bson.D{{Key: "x", Value: int64(20)}}},
		})
		if err != nil {
			t.Fatalf("marshal bRaw2: %v", err)
		}
		if _, err := brCol.Insert([]byte("b2"), bRaw2); err != nil {
			t.Fatalf("insert b2: %v", err)
		}
		var grpVal string
		var grpCnt, grpRN int64
		if err := db.QueryRow(
			`SELECT JSON_EXTRACT(p._doc, '$.x'), COUNT(*), ROW_NUMBER() OVER () FROM ar_qdoc_bson_r p GROUP BY p._doc`,
		).Scan(&grpVal, &grpCnt, &grpRN); err != nil {
			t.Fatalf("grouped window JSON_EXTRACT(p._doc, '$.x'): %v", err)
		}
		if grpVal != "20" || grpCnt != 2 {
			t.Fatalf("grouped window JSON_EXTRACT(p._doc, '$.x') = (%q, cnt=%d), want (\"20\", cnt=2)", grpVal, grpCnt)
		}

		// 5. Windowed UNNEST alias must NOT shadow whole-document JSON reads
		//    (_doc->>'elem', static JSON_EXTRACT(_doc, '$.elem'), dynamic JSON_EXTRACT(_doc, p)).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_unnest_shadow",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_unnest_shadow: %v", err)
		}
		usCol, _ := mgr.OpenCollection("ar_unnest_shadow")
		if _, err := usCol.Insert([]byte("u1"), []byte(`{"elem":"stored","items":["expanded"],"p":"$.elem"}`)); err != nil {
			t.Fatalf("insert ar_unnest_shadow: %v", err)
		}
		var uBare, uArrow, uStatic, uDyn string
		var uRN int64
		if err := db.QueryRow(
			`SELECT elem, _doc->>'elem', JSON_EXTRACT(_doc, '$.elem'), JSON_EXTRACT(_doc, p), ROW_NUMBER() OVER () FROM ar_unnest_shadow, UNNEST(items) AS elem`,
		).Scan(&uBare, &uArrow, &uStatic, &uDyn, &uRN); err != nil {
			t.Fatalf("windowed UNNEST shadow query: %v", err)
		}
		if uBare != "expanded" || uArrow != "stored" || uStatic != "stored" || uDyn != "stored" {
			t.Fatalf("windowed UNNEST shadow got bare=%q arrow=%q static=%q dyn=%q, want expanded/stored/stored/stored",
				uBare, uArrow, uStatic, uDyn)
		}

		// 6. Extended BSON read and RETURNING that do NOT use JSON_EXTRACT must
		//    not retain/charge a second full raw BSON copy under a tight budget.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_tight_mem",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_tight_mem: %v", err)
		}
		tmCol, _ := mgr.OpenCollection("ar_bson_tight_mem")
		bigPad := strings.Repeat("Z", 32<<10)
		bigRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "pad", Value: bigPad},
		})
		if err != nil {
			t.Fatalf("marshal bigRaw: %v", err)
		}
		if _, err := tmCol.Insert([]byte("t1"), bigRaw); err != nil {
			t.Fatalf("insert t1: %v", err)
		}
		// Tight budget large enough for decoded fields + ExtJSON payload (and
		// result row) but strictly smaller than adding a redundant 32 KiB raw
		// BSON copy per row.
		tightLimit := int64(len(bigRaw)*2 + 12<<10)
		tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(tightLimit))
		defer func() { _ = tightDB.Close() }()
		var gotID, gotRN int64
		if err := tightDB.QueryRow(`SELECT id, ROW_NUMBER() OVER () FROM ar_bson_tight_mem`).Scan(&gotID, &gotRN); err != nil {
			t.Fatalf("tight-budget extended BSON read without JSON_EXTRACT failed: %v", err)
		}
		if gotID != 1 || gotRN != 1 {
			t.Fatalf("tight-budget extended BSON read got (%d, %d), want (1, 1)", gotID, gotRN)
		}
		// RETURNING charges decoded fields + ExtJSON payload during scan and
		// row assembly (~4x payload), strictly below retaining a 5th raw BSON copy.
		retTightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(int64(len(bigRaw)*4+12<<10)))
		defer func() { _ = retTightDB.Close() }()
		var retID int64
		if err := retTightDB.QueryRow(`INSERT INTO ar_bson_tight_mem (id, pad) VALUES (2, ?) RETURNING id`, bigPad).Scan(&retID); err != nil {
			t.Fatalf("tight-budget BSON INSERT RETURNING id failed: %v", err)
		}
		if retID != 2 {
			t.Fatalf("tight-budget BSON INSERT RETURNING id = %d, want 2", retID)
		}

		// 7. Transactional DML joins (UPDATE ... FROM / DELETE ... USING) must
		//    preserve raw BSON demand when JSON_EXTRACT appears only in SET or
		//    RETURNING (not in WHERE).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_tx_dml_bson_join",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_tx_dml_bson_join: %v", err)
		}
		txJoinCol, _ := mgr.OpenCollection("ar_tx_dml_bson_join")
		wantTxBin := []byte{0xde, 0xad, 0xbe, 0xef}
		txJoinRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "tag", Value: "init"},
			{Key: "bin", Value: bson.Binary{Subtype: 0x00, Data: wantTxBin}},
		})
		if err != nil {
			t.Fatalf("marshal txJoinRaw: %v", err)
		}
		if _, err := txJoinCol.Insert([]byte("j1"), txJoinRaw); err != nil {
			t.Fatalf("insert j1: %v", err)
		}
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("db.Begin: %v", err)
		}
		var updBin any
		if err := tx.QueryRow(`UPDATE ar_tx_dml_bson_join AS t SET tag = 'upd' FROM (SELECT 1 AS k) AS s WHERE t.id = s.k RETURNING JSON_EXTRACT(t._doc, '$.bin')`).Scan(&updBin); err != nil {
			_ = tx.Rollback()
			t.Fatalf("tx UPDATE FROM RETURNING JSON_EXTRACT(t._doc, '$.bin'): %v", err)
		}
		updBytes, ok := updBin.([]byte)
		if !ok || !bytes.Equal(updBytes, wantTxBin) {
			_ = tx.Rollback()
			t.Fatalf("tx UPDATE FROM RETURNING $.bin = (%T %v), want []byte(%x)", updBin, updBin, wantTxBin)
		}
		var delBin any
		if err := tx.QueryRow(`DELETE FROM ar_tx_dml_bson_join AS t USING (SELECT 1 AS k) AS s WHERE t.id = s.k RETURNING JSON_EXTRACT(t._doc, '$.bin')`).Scan(&delBin); err != nil {
			_ = tx.Rollback()
			t.Fatalf("tx DELETE USING RETURNING JSON_EXTRACT(t._doc, '$.bin'): %v", err)
		}
		delBytes, ok := delBin.([]byte)
		if !ok || !bytes.Equal(delBytes, wantTxBin) {
			_ = tx.Rollback()
			t.Fatalf("tx DELETE USING RETURNING $.bin = (%T %v), want []byte(%x)", delBin, delBin, wantTxBin)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("tx.Commit: %v", err)
		}

		// 8. PRRT_kwDOWSOVKs7KdUTd: In SQL mode, inline chained
		//    JSON_EXTRACT(JSON_EXTRACT(_doc, '$.when'), '$.$date') agrees with
		//    subquery-projected JSON_EXTRACT(sub.w, '$.$date') (both return NULL
		//    because inner $.when projects as an epoch-ms Int64), while single-call
		//    JSON_EXTRACT(_doc, '$.when.$date') still returns the ISO-8601 string
		//    in both streaming and materialized paths.
		whenDT := bson.NewDateTimeFromTime(time.Date(2025, 4, 5, 6, 7, 8, 0, time.UTC))
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_dt",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_dt: %v", err)
		}
		dtCol, err := mgr.OpenCollection("ar_bson_dt")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_dt: %v", err)
		}
		dtRaw, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "when", Value: whenDT},
		})
		if err != nil {
			t.Fatalf("marshal ar_bson_dt: %v", err)
		}
		if _, err := dtCol.Insert([]byte("d1"), dtRaw); err != nil {
			t.Fatalf("insert ar_bson_dt: %v", err)
		}
		var sDirectDate, mDirectDate string
		var mDirectRN int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.when.$date') FROM ar_bson_dt`).Scan(&sDirectDate); err != nil {
			t.Fatalf("streaming direct JSON_EXTRACT($.when.$date): %v", err)
		}
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(_doc, '$.when.$date') FROM ar_bson_dt`).Scan(&mDirectRN, &mDirectDate); err != nil {
			t.Fatalf("materialized direct JSON_EXTRACT($.when.$date): %v", err)
		}
		if !strings.Contains(sDirectDate, "2025-04-05T06:07:08") || mDirectDate != sDirectDate {
			t.Fatalf("direct $.when.$date = (%q, %q), want ISO-8601 parity", sDirectDate, mDirectDate)
		}
		var sNestDate, mNestDate, projNestDate stdsql.NullString
		var mNestRN int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(JSON_EXTRACT(_doc, '$.when'), '$.$date') FROM ar_bson_dt`).Scan(&sNestDate); err != nil {
			t.Fatalf("streaming nested JSON_EXTRACT($.when, $.$date): %v", err)
		}
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY id), JSON_EXTRACT(JSON_EXTRACT(_doc, '$.when'), '$.$date') FROM ar_bson_dt`).Scan(&mNestRN, &mNestDate); err != nil {
			t.Fatalf("materialized nested JSON_EXTRACT($.when, $.$date): %v", err)
		}
		if err := db.QueryRow(`SELECT JSON_EXTRACT(sub.w, '$.$date') FROM (SELECT JSON_EXTRACT(_doc, '$.when') AS w FROM ar_bson_dt) AS sub`).Scan(&projNestDate); err != nil {
			t.Fatalf("projected nested JSON_EXTRACT(sub.w, $.$date): %v", err)
		}
		if sNestDate.Valid || mNestDate.Valid || projNestDate.Valid {
			t.Fatalf("SQL chained $.when -> $.$date = (stream=%+v, mat=%+v, proj=%+v), want all NULL for projection-boundary parity", sNestDate, mNestDate, projNestDate)
		}

		// 9. Correlated LATERAL JSON_EXTRACT(s._doc, '$.when') returns integer epoch
		//    milliseconds matching direct outer extraction.
		var latDirect, latInner int64
		if err := db.QueryRow(`SELECT JSON_EXTRACT(s._doc, '$.when'), l.w FROM ar_bson_dt AS s CROSS JOIN LATERAL (SELECT JSON_EXTRACT(s._doc, '$.when') AS w) AS l`).Scan(&latDirect, &latInner); err != nil {
			t.Fatalf("correlated LATERAL JSON_EXTRACT(s._doc, '$.when'): %v", err)
		}
		if latDirect != int64(whenDT) || latInner != int64(whenDT) {
			t.Fatalf("LATERAL $.when = (direct=%d, lateral=%d), want %d", latDirect, latInner, int64(whenDT))
		}

		// 10. UPDATE FROM / DELETE USING with JSON_EXTRACT only in JOIN ON or WHERE
		//     (including BEFORE DELETE ROW trigger count and transaction execution).
		if _, err := db.Exec(`CREATE TABLE ar_joinon_tgt (id INT PRIMARY KEY, val TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE ar_joinon_tgt: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE ar_joinon_log (id INT PRIMARY KEY, tag TEXT) ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE ar_joinon_log: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar_joinon_tgt (id, val) VALUES (1, 'init')`); err != nil {
			t.Fatalf("INSERT ar_joinon_tgt: %v", err)
		}
		if _, err := db.Exec(`CREATE FUNCTION ar_joinon_del_trig() RETURNS TRIGGER AS $$ INSERT INTO ar_joinon_log (id, tag) VALUES (1, 'fired'); $$ LANGUAGE SQL`); err != nil {
			t.Fatalf("CREATE FUNCTION ar_joinon_del_trig: %v", err)
		}
		if _, err := db.Exec(`CREATE TRIGGER trg_ar_joinon_del BEFORE DELETE ON ar_joinon_tgt FOR EACH ROW EXECUTE FUNCTION ar_joinon_del_trig()`); err != nil {
			t.Fatalf("CREATE TRIGGER trg_ar_joinon_del: %v", err)
		}
		txJoinOn, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin txJoinOn: %v", err)
		}
		if _, err := txJoinOn.Exec(fmt.Sprintf(`UPDATE ar_joinon_tgt AS t SET val = 'hit' FROM (SELECT 1 AS k) AS a JOIN ar_bson_dt AS s ON s.id = a.k AND JSON_EXTRACT(s._doc, '$.when') = %d WHERE t.id = a.k`, int64(whenDT))); err != nil {
			_ = txJoinOn.Rollback()
			t.Fatalf("tx UPDATE FROM JOIN ON $.when: %v", err)
		}
		var gotVal string
		if err := txJoinOn.QueryRow(`SELECT val FROM ar_joinon_tgt WHERE id = 1`).Scan(&gotVal); err != nil || gotVal != "hit" {
			_ = txJoinOn.Rollback()
			t.Fatalf("after tx UPDATE FROM JOIN ON $.when: val=(%q, %v), want hit", gotVal, err)
		}
		if _, err := txJoinOn.Exec(fmt.Sprintf(`DELETE FROM ar_joinon_tgt AS t USING ar_bson_dt AS s WHERE t.id = s.id AND JSON_EXTRACT(s._doc, '$.when') = %d`, int64(whenDT))); err != nil {
			_ = txJoinOn.Rollback()
			t.Fatalf("tx DELETE USING WHERE $.when with BEFORE DELETE trigger: %v", err)
		}
		var trigTag string
		if err := txJoinOn.QueryRow(`SELECT tag FROM ar_joinon_log WHERE id = 1`).Scan(&trigTag); err != nil || trigTag != "fired" {
			_ = txJoinOn.Rollback()
			t.Fatalf("BEFORE DELETE trigger on DELETE USING WHERE $.when: tag=(%q, %v), want fired", trigTag, err)
		}
		if err := txJoinOn.Commit(); err != nil {
			t.Fatalf("Commit txJoinOn: %v", err)
		}

		// 11. Declared 'doc' column stays ahead of a joined aliased table whose
		//     physical name is 'doc' (CROSS JOIN doc AS r), in both SELECT and UPDATE FROM.
		if _, err := db.Exec(`CREATE TABLE ar_lhs_has_doc (id INT PRIMARY KEY, doc TEXT, city TEXT)`); err != nil {
			t.Fatalf("CREATE ar_lhs_has_doc: %v", err)
		}
		if _, err := db.Exec(`CREATE TABLE doc (id INT PRIMARY KEY, city TEXT)`); err != nil {
			t.Fatalf("CREATE doc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar_lhs_has_doc (id, doc, city) VALUES (1, '{"city":"from_col"}', 'init')`); err != nil {
			t.Fatalf("INSERT ar_lhs_has_doc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO doc (id, city) VALUES (1, 'from_table')`); err != nil {
			t.Fatalf("INSERT doc: %v", err)
		}
		var gotArrowCity, gotExtractCity string
		var docRN int64
		if err := db.QueryRow(`SELECT ROW_NUMBER() OVER (ORDER BY l.id), doc->>'city', JSON_EXTRACT(doc, '$.city') FROM ar_lhs_has_doc AS l CROSS JOIN doc AS r`).Scan(&docRN, &gotArrowCity, &gotExtractCity); err != nil {
			t.Fatalf("SELECT doc->>'city' CROSS JOIN doc AS r: %v", err)
		}
		if gotArrowCity != "from_col" || gotExtractCity != "from_col" {
			t.Fatalf("declared doc col shadowed by aliased physical table doc: arrow=%q extract=%q, want from_col", gotArrowCity, gotExtractCity)
		}
		var retDocCity string
		if err := db.QueryRow(`UPDATE ar_lhs_has_doc AS l SET city = doc->>'city' FROM doc AS r WHERE l.id = r.id RETURNING doc->>'city'`).Scan(&retDocCity); err != nil {
			t.Fatalf("UPDATE FROM doc AS r RETURNING doc->>'city': %v", err)
		}
		if retDocCity != "from_col" {
			t.Fatalf("UPDATE FROM doc AS r RETURNING doc->>'city' = %q, want from_col", retDocCity)
		}

		// 12. Covering index-only COUNT(*) for simple top-level BSON JSON_EXTRACT(_doc, '$.status') = 'active'
		//     reads 0 primary documents.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_cov",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
			Indexes: []collections.IndexDefinition{{
				Name:      "idx_status",
				Field:     "status",
				ValueType: collections.IndexValueBSONOrderedV2,
			}},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_cov: %v", err)
		}
		covCol, err := mgr.OpenCollection("ar_bson_cov")
		if err != nil {
			t.Fatalf("OpenCollection ar_bson_cov: %v", err)
		}
		for i, st := range []string{"active", "inactive", "active"} {
			raw, err := bson.Marshal(bson.D{
				{Key: "id", Value: int64(i + 1)},
				{Key: "status", Value: st},
			})
			if err != nil {
				t.Fatalf("marshal ar_bson_cov %d: %v", i, err)
			}
			if _, err := covCol.Insert([]byte(fmt.Sprintf("c%d", i)), raw); err != nil {
				t.Fatalf("insert ar_bson_cov %d: %v", i, err)
			}
		}
		covPlan, err := query.Compile(covCol, mgr, query.QueryPlan{
			CollectionName: "ar_bson_cov",
			Filter:         query.Eq(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.status"))), query.Lit(query.StringValue("active"))),
			GroupBy: &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile ar_bson_cov: %v", err)
		}
		if covPlan.Explain().Route != query.RouteCoveringIndex {
			t.Fatalf("ar_bson_cov route = %v, want RouteCoveringIndex", covPlan.Explain().Route)
		}
		covRes, err := covPlan.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute ar_bson_cov: %v", err)
		}
		if covRes.Stats.PrimaryDocsRead != 0 {
			t.Fatalf("ar_bson_cov PrimaryDocsRead = %d, want 0", covRes.Stats.PrimaryDocsRead)
		}
		if len(covRes.Rows) != 1 || covRes.Rows[0].Values[0].I64 != 2 {
			t.Fatalf("ar_bson_cov result = %+v, want cnt=2", covRes.Rows)
		}
	})

	t.Run("autoreview_6556644693_and_coderabbit_6556589384_regressions", func(t *testing.T) {
		// 1. Preserve expression provenance when selecting an alias in native compiler
		//    (explicit all-false DocBackedCols preserved across materialization).
		if _, err := db.Exec(`CREATE TABLE ar_alias_prov (id INT PRIMARY KEY, s TEXT)`); err != nil {
			t.Fatalf("CREATE ar_alias_prov: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar_alias_prov VALUES (1, '{"x":9}')`); err != nil {
			t.Fatalf("INSERT ar_alias_prov: %v", err)
		}
		var pX, qX int64
		if err := db.QueryRow(`
			SELECT JSON_EXTRACT(d, '$.p.x'), JSON_EXTRACT(d, '$.q.x')
			FROM (SELECT '{"x":7}' AS p, p AS q, COUNT(*) AS n FROM ar_alias_prov) AS d
		`).Scan(&pX, &qX); err != nil {
			t.Fatalf("alias provenance query: %v", err)
		}
		if pX != 7 || qX != 7 {
			t.Fatalf("alias provenance got (%d, %d), want (7, 7)", pX, qX)
		}
		// Physical-field alias must remain doc-backed (opaque string).
		var physQ stdsql.NullInt64
		if err := db.QueryRow(`
			SELECT JSON_EXTRACT(d, '$.q.x')
			FROM (SELECT s AS p, p AS q, COUNT(*) AS n FROM ar_alias_prov GROUP BY s) AS d
		`).Scan(&physQ); err != nil {
			t.Fatalf("physical alias provenance query: %v", err)
		}
		if physQ.Valid {
			t.Fatalf("physical field alias should remain opaque doc-backed string, got %d", physQ.Int64)
		}

		// 2. Bind bare source roots in extended executor (`ON l.fk = r."a.b" GROUP BY r`).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_root_l",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_root_l: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_root_r",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_root_r: %v", err)
		}
		rlCol, _ := mgr.OpenCollection("ar_root_l")
		rrCol, _ := mgr.OpenCollection("ar_root_r")
		_, _ = rlCol.Insert([]byte("l1"), []byte(`{"id":1,"fk":1}`))
		_, _ = rlCol.Insert([]byte("l2"), []byte(`{"id":2,"fk":2}`))
		_, _ = rrCol.Insert([]byte("r1"), []byte(`{"id":1,"a.b":1,"a":{"b":1}}`))
		_, _ = rrCol.Insert([]byte("r2"), []byte(`{"id":2,"a.b":2,"a":{"b":2}}`))
		collectCounts := func(q string) []int64 {
			rows, err := db.Query(q)
			if err != nil {
				t.Fatalf("query %q: %v", q, err)
			}
			defer rows.Close()
			var out []int64
			for rows.Next() {
				var c int64
				if err := rows.Scan(&c); err != nil {
					t.Fatalf("scan %q: %v", q, err)
				}
				out = append(out, c)
			}
			return out
		}
		cNative := collectCounts(`SELECT COUNT(*) FROM ar_root_l AS l JOIN ar_root_r AS r ON l.fk = r.id GROUP BY r`)
		cExt := collectCounts(`SELECT COUNT(*) FROM ar_root_l AS l JOIN ar_root_r AS r ON l.fk = r."a.b" GROUP BY r`)
		if len(cNative) != 2 || len(cExt) != 2 || cExt[0] != 1 || cExt[1] != 1 {
			t.Fatalf("GROUP BY bare source root r: native=%v ext=%v, want [1 1]", cNative, cExt)
		}

		// 3. Nested BSON JSON_EXTRACT:
		//    - BSON string with outer '$' reparses JSON string into JSON object (not raw string).
		//    - Missing inner with erroring dynamic outer path returns NULL without evaluating outer path.
		//    - JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj'), '$.when') matches extracting '$.when' from projected obj.
		//    - Correlated lateral JSON_TABLE column DEFAULT is the sole JSON_EXTRACT from outer BSON.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_nest",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_nest: %v", err)
		}
		bnCol, _ := mgr.OpenCollection("ar_bson_nest")
		dtMs := int64(1710000000000)
		rawBN, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "payload", Value: `{"x":1}`},
			{Key: "when", Value: bson.DateTime(dtMs)},
			{Key: "obj", Value: bson.D{{Key: "when", Value: bson.DateTime(dtMs)}}},
		})
		if err != nil {
			t.Fatalf("marshal ar_bson_nest: %v", err)
		}
		if _, err := bnCol.Insert([]byte("b1"), rawBN); err != nil {
			t.Fatalf("insert ar_bson_nest: %v", err)
		}
		reparsedPlan, err := query.Compile(bnCol, mgr, query.QueryPlan{
			CollectionName: "ar_bson_nest",
			PostProject: []query.NamedExpr{{
				Name: "p",
				Expr: query.Call("JSON_EXTRACT",
					query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.payload"))),
					query.Lit(query.StringValue("$")),
				),
			}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile nested root reparse: %v", err)
		}
		reparsedRes, err := reparsedPlan.Execute(context.Background())
		if err != nil {
			t.Fatalf("execute nested root reparse: %v", err)
		}
		if len(reparsedRes.Rows) != 1 || reparsedRes.Rows[0].Values[0].Kind != query.KindObject {
			t.Fatalf("JSON_EXTRACT(JSON_EXTRACT(_doc, '$.payload'), '$') got %+v, want KindObject", reparsedRes.Rows)
		}
		var shortCircuit stdsql.NullString
		if err := db.QueryRow(`SELECT JSON_EXTRACT(JSON_EXTRACT(_doc, '$.missing'), CAST(1/0 AS TEXT)) FROM ar_bson_nest`).Scan(&shortCircuit); err != nil {
			t.Fatalf("missing inner with erroring dynamic outer path should short-circuit NULL: %v", err)
		}
		if shortCircuit.Valid {
			t.Fatalf("shortCircuit = %q, want NULL", shortCircuit.String)
		}
		var directObjWhen int64
		var inlineObjWhen, projObjWhen string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.obj.when'), JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj'), '$.when') FROM ar_bson_nest`).Scan(&directObjWhen, &inlineObjWhen); err != nil {
			t.Fatalf("direct vs inline obj.when: %v", err)
		}
		if err := db.QueryRow(`SELECT JSON_EXTRACT(sub.o, '$.when') FROM (SELECT JSON_EXTRACT(_doc, '$.obj') AS o FROM ar_bson_nest) AS sub`).Scan(&projObjWhen); err != nil {
			t.Fatalf("projected obj.when: %v", err)
		}
		if directObjWhen != dtMs || inlineObjWhen != projObjWhen || !strings.Contains(inlineObjWhen, "2024-03-09T") {
			t.Fatalf("direct/inline/projected obj.when = (%d, %q, %q), want (%d, parity $date object)", directObjWhen, inlineObjWhen, projObjWhen, dtMs)
		}
		var inlineObjWhenDate, projObjWhenDate string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj'), '$.when.$date') FROM ar_bson_nest`).Scan(&inlineObjWhenDate); err != nil {
			t.Fatalf("inline obj.when.$date: %v", err)
		}
		if err := db.QueryRow(`SELECT JSON_EXTRACT(sub.o, '$.when.$date') FROM (SELECT JSON_EXTRACT(_doc, '$.obj') AS o FROM ar_bson_nest) AS sub`).Scan(&projObjWhenDate); err != nil {
			t.Fatalf("projected obj.when.$date: %v", err)
		}
		if inlineObjWhenDate != projObjWhenDate || !strings.HasPrefix(inlineObjWhenDate, "2024-03-09T") {
			t.Fatalf("inline vs projected obj.when.$date mismatch: inline=%q projected=%q", inlineObjWhenDate, projObjWhenDate)
		}
		var jtDefault int64
		if err := db.QueryRow(`
			SELECT jt.w
			FROM ar_bson_nest AS b
			CROSS JOIN LATERAL JSON_TABLE('{"a":1}', '$' COLUMNS (
				w BIGINT PATH '$.missing' DEFAULT JSON_EXTRACT(b._doc, '$.when') ON EMPTY
			)) AS jt
		`).Scan(&jtDefault); err != nil {
			t.Fatalf("lateral JSON_TABLE column default BSON DateTime: %v", err)
		}
		if jtDefault != dtMs {
			t.Fatalf("lateral JSON_TABLE column default got %d, want %d", jtDefault, dtMs)
		}

		// 4. Constant-only JSON_EXTRACT('{"x":1}', '$.x') does NOT retain raw BSON under tight budget.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_const_mem",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_const_mem: %v", err)
		}
		bcmCol, _ := mgr.OpenCollection("ar_bson_const_mem")
		rawBig, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "pad", Value: strings.Repeat("a", 32768)},
		})
		if err != nil {
			t.Fatalf("marshal ar_bson_const_mem: %v", err)
		}
		if _, err := bcmCol.Insert([]byte("m1"), rawBig); err != nil {
			t.Fatalf("insert ar_bson_const_mem: %v", err)
		}
		tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(77902))
		defer func() { _ = tightDB.Close() }()
		var constExt, constRN int64
		if err := tightDB.QueryRow(`SELECT JSON_EXTRACT('{"x":1}', '$.x'), ROW_NUMBER() OVER () FROM ar_bson_const_mem`).Scan(&constExt, &constRN); err != nil {
			t.Fatalf("constant-only JSON_EXTRACT should not retain raw BSON under tight budget: %v", err)
		}
		if constExt != 1 || constRN != 1 {
			t.Fatalf("constant-only JSON_EXTRACT got (%d, %d), want (1, 1)", constExt, constRN)
		}

		// 5. UPDATE RETURNING preflight accounts for post-update growth BEFORE committing mutation.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_upd_mem",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_upd_mem: %v", err)
		}
		bumCol, _ := mgr.OpenCollection("ar_bson_upd_mem")
		rawSmall, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "pad", Value: "old"},
		})
		if err != nil {
			t.Fatalf("marshal ar_bson_upd_mem: %v", err)
		}
		if _, err := bumCol.Insert([]byte("u1"), rawSmall); err != nil {
			t.Fatalf("insert ar_bson_upd_mem: %v", err)
		}
		updDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(143360))
		defer func() { _ = updDB.Close() }()
		var retID int64
		err = updDB.QueryRow(`UPDATE ar_bson_upd_mem SET pad = REPEAT('x', 32768) WHERE id = 1 RETURNING JSON_EXTRACT(_doc, '$.id')`).Scan(&retID)
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("UPDATE RETURNING JSON_EXTRACT(_doc, ...) err = %v, want ErrMemoryLimitExceeded", err)
		}
		var padLen int64
		if err := db.QueryRow(`SELECT LENGTH(pad) FROM ar_bson_upd_mem WHERE id = 1`).Scan(&padLen); err != nil {
			t.Fatalf("verify unmutated pad length: %v", err)
		}
		if padLen != 3 {
			t.Fatalf("UPDATE mutated storage despite RETURNING budget error: LENGTH(pad) = %d, want 3", padLen)
		}
		// Control: RETURNING id at the same budget succeeds.
		if err := updDB.QueryRow(`UPDATE ar_bson_upd_mem SET pad = REPEAT('x', 32768) WHERE id = 1 RETURNING id`).Scan(&retID); err != nil {
			t.Fatalf("control UPDATE RETURNING id at same budget failed: %v", err)
		}
		if retID != 1 {
			t.Fatalf("control UPDATE RETURNING id = %d, want 1", retID)
		}

		// 6. Autoreview 6556885380 regressions:
		//    - Row-dependent inner/outer paths on BSON DateTime wrapper extraction.
		//    - Correlated LATERAL literal BSON wrapper extraction.
		//    - Bracket-shaped literal key `[0]` holding BSON DateTime (`$.[0].$date`).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_wrap_dyn",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_wrap_dyn: %v", err)
		}
		bwdCol, _ := mgr.OpenCollection("ar_bson_wrap_dyn")
		wantDateISO := time.UnixMilli(dtMs).UTC().Format(time.RFC3339Nano)
		rawDyn, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "when", Value: bson.DateTime(dtMs)},
			{Key: "[0]", Value: bson.DateTime(dtMs)},
			{Key: "u", Value: bson.Undefined{}},
			{Key: "inner_p", Value: "$.when"},
			{Key: "outer_p", Value: "$.$date"},
		})
		if err != nil {
			t.Fatalf("marshal ar_bson_wrap_dyn: %v", err)
		}
		if _, err := bwdCol.Insert([]byte("w1"), rawDyn); err != nil {
			t.Fatalf("insert ar_bson_wrap_dyn: %v", err)
		}
		var dynInner, dynOuter, latDate stdsql.NullString
		var bracketDate string
		var nestedUndef bool
		if err := db.QueryRow(`
			SELECT
				JSON_EXTRACT(JSON_EXTRACT(_doc, inner_p), '$.$date'),
				JSON_EXTRACT(JSON_EXTRACT(_doc, '$.when'), outer_p),
				JSON_EXTRACT(_doc, '$.[0].$date'),
				JSON_EXTRACT(JSON_EXTRACT(_doc, '$.u'), '$.$undefined')
			FROM ar_bson_wrap_dyn
		`).Scan(&dynInner, &dynOuter, &bracketDate, &nestedUndef); err != nil {
			t.Fatalf("dynamic inner/outer, bracket key, and Undefined BSON wrapper extraction: %v", err)
		}
		if dynInner.Valid || dynOuter.Valid || bracketDate != wantDateISO || !nestedUndef {
			t.Fatalf("BSON wrapper extraction got (dynInner=%+v, dynOuter=%+v, bracket=%q, undef=%v), want NULL/NULL/%q/true",
				dynInner, dynOuter, bracketDate, nestedUndef, wantDateISO)
		}
		if err := db.QueryRow(`
			SELECT lat.d
			FROM ar_bson_wrap_dyn AS s
			CROSS JOIN LATERAL (
				SELECT JSON_EXTRACT(JSON_EXTRACT(s._doc, '$.when'), '$.$date') AS d
			) AS lat
		`).Scan(&latDate); err != nil {
			t.Fatalf("correlated LATERAL BSON wrapper extraction: %v", err)
		}
		if latDate.Valid {
			t.Fatalf("correlated LATERAL chained BSON DateTime wrapper extraction got %+v, want NULL", latDate)
		}

		// 7. Autoreview 6557095670 & 6557044xxx regressions:
		//    - Nested BSON wrapper traversal through intermediate object and array (`$.obj` -> `$.bin.$binary.subType`, `$.arr` -> `$[0].bin.$binary.subType`).
		//    - Lateral BSON extraction respects visible `public` outer relation alias.
		//    - Selective BSON JSON_EXTRACT filter uses RouteIndexedRowScan and examines only indexed candidates.
		rawNestWrap, err := bson.Marshal(bson.D{
			{Key: "id", Value: int64(2)},
			{Key: "obj", Value: bson.D{
				{Key: "bin", Value: bson.Binary{Subtype: 0x05, Data: []byte("hi")}},
				{Key: "when", Value: bson.DateTime(dtMs)},
			}},
			{Key: "arr", Value: bson.A{
				bson.D{{Key: "bin", Value: bson.Binary{Subtype: 0x04, Data: []byte("yo")}}},
			}},
		})
		if err != nil {
			t.Fatalf("marshal rawNestWrap: %v", err)
		}
		if _, err := bwdCol.Insert([]byte("w2"), rawNestWrap); err != nil {
			t.Fatalf("insert w2: %v", err)
		}
		var objSubType, arrSubType string
		if err := db.QueryRow(`
			SELECT
				JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj'), '$.bin.$binary.subType'),
				JSON_EXTRACT(JSON_EXTRACT(_doc, '$.arr'), '$[0].bin.$binary.subType')
			FROM ar_bson_wrap_dyn WHERE id = 2
		`).Scan(&objSubType, &arrSubType); err != nil {
			t.Fatalf("nested object/array BSON binary wrapper extraction: %v", err)
		}
		if objSubType != "05" || arrSubType != "04" {
			t.Fatalf("nested BSON binary subType got (obj=%q, arr=%q), want (05, 04)", objSubType, arrSubType)
		}

		// Visible `public` alias in lateral must NOT be stripped to read BSON source `b`.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_pub_shadow_b",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_pub_shadow_b: %v", err)
		}
		psbCol, _ := mgr.OpenCollection("ar_pub_shadow_b")
		rawPSB, _ := bson.Marshal(bson.D{{Key: "id", Value: int64(1)}, {Key: "x", Value: "from_bson_b"}})
		_, _ = psbCol.Insert([]byte("b1"), rawPSB)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_pub_shadow_pub",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_pub_shadow_pub: %v", err)
		}
		pspCol, _ := mgr.OpenCollection("ar_pub_shadow_pub")
		_, _ = pspCol.Insert([]byte("p1"), []byte(`{"id":1,"b":{"_doc":{"x":"from_public_alias"}}}`))
		var gotPubX string
		if err := db.QueryRow(`
			SELECT lat.v
			FROM ar_pub_shadow_b AS b
			JOIN ar_pub_shadow_pub AS public ON b.id = public.id
			CROSS JOIN LATERAL (SELECT JSON_EXTRACT(public.b._doc, '$.x') AS v) AS lat
		`).Scan(&gotPubX); err != nil {
			t.Fatalf("lateral visible public alias query: %v", err)
		}
		if gotPubX != "from_public_alias" {
			t.Fatalf("lateral visible public alias got %q, want from_public_alias", gotPubX)
		}

		// Row-returning selective BSON JSON_EXTRACT filter uses RouteIndexedRowScan
		// and examines only indexed candidates (both direct BSON string eq and
		// independent indexed conjunct + residual BSON JSON_EXTRACT with OFFSET/LIMIT).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_idx_rows",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_status", Field: "status", ValueType: collections.IndexValueBSONOrderedV2},
				{Name: "idx_tag", Field: "tag", ValueType: collections.IndexValueBSONOrderedV2},
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_idx_rows: %v", err)
		}
		birCol, _ := mgr.OpenCollection("ar_bson_idx_rows")
		for i := 0; i < 20; i++ {
			st := "cold"
			tag := "other"
			if i == 3 || i == 11 {
				st = "hot"
			}
			if i == 4 || i == 5 || i == 6 {
				tag = "target"
			}
			raw, _ := bson.Marshal(bson.D{
				{Key: "id", Value: int64(i)},
				{Key: "status", Value: st},
				{Key: "tag", Value: tag},
				{Key: "when", Value: bson.DateTime(dtMs + int64(i)*1000)},
			})
			_, _ = birCol.Insert([]byte(fmt.Sprintf("r%02d", i)), raw)
		}
		idxPlan1, err := query.Compile(birCol, mgr, query.QueryPlan{
			CollectionName: "ar_bson_idx_rows",
			Filter:         query.Eq(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.status"))), query.Lit(query.StringValue("hot"))),
			PostProject:    []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile idxPlan1: %v", err)
		}
		if idxPlan1.Explain().Route != query.RouteIndexedRowScan {
			t.Fatalf("idxPlan1 route = %v, want RouteIndexedRowScan", idxPlan1.Explain().Route)
		}
		res1, err := idxPlan1.Execute(context.Background())
		if err != nil {
			t.Fatalf("exec idxPlan1: %v", err)
		}
		if len(res1.Rows) != 2 || res1.Stats.RowsExamined != 2 {
			t.Fatalf("idxPlan1 rows=%d examined=%d, want 2/2", len(res1.Rows), res1.Stats.RowsExamined)
		}

		// Independent indexed conjunct (`tag = 'target'`) + residual BSON JSON_EXTRACT + OFFSET 1 LIMIT 1.
		idxPlan2, err := query.Compile(birCol, mgr, query.QueryPlan{
			CollectionName: "ar_bson_idx_rows",
			Filter: query.And(
				query.Eq(query.Field("tag"), query.Lit(query.StringValue("target"))),
				query.Gte(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.when"))), query.Lit(query.Int64Value(dtMs+5000))),
			),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
			Offset:      1,
			Limit:       1,
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("compile idxPlan2: %v", err)
		}
		if idxPlan2.Explain().Route != query.RouteIndexedRowScan {
			t.Fatalf("idxPlan2 route = %v, want RouteIndexedRowScan", idxPlan2.Explain().Route)
		}
		res2, err := idxPlan2.Execute(context.Background())
		if err != nil {
			t.Fatalf("exec idxPlan2: %v", err)
		}
		if len(res2.Rows) != 1 || res2.Rows[0].Values[0].I64 != 6 || res2.Stats.RowsExamined != 3 {
			t.Fatalf("idxPlan2 got rows=%+v examined=%d, want [id=6] examined=3", res2.Rows, res2.Stats.RowsExamined)
		}

		// 8. Codex P2 (PRRT_kwDOWSOVKs7KXUsm): inner LATERAL alias reusing an outer
		//    BSON table alias must shadow whole-document references (`JSON_EXTRACT(l, '$.n')`).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_lat_shadow_lhs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_lat_shadow_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_lat_shadow_rhs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_lat_shadow_rhs: %v", err)
		}
		lshCol, _ := mgr.OpenCollection("ar_lat_shadow_lhs")
		rshCol, _ := mgr.OpenCollection("ar_lat_shadow_rhs")
		rawLHS, _ := bson.Marshal(bson.D{{Key: "outer_id", Value: int64(1)}, {Key: "n", Value: "from_outer"}})
		rawRHS, _ := bson.Marshal(bson.D{{Key: "id", Value: int64(1)}, {Key: "n", Value: "from_inner"}})
		_, _ = lshCol.Insert([]byte("l1"), rawLHS)
		_, _ = rshCol.Insert([]byte("r1"), rawRHS)
		var shadowGot string
		if err := db.QueryRow(`
			SELECT s.v
			FROM ar_lat_shadow_lhs AS l
			CROSS JOIN LATERAL (
				SELECT JSON_EXTRACT(l, '$.n') AS v
				FROM ar_lat_shadow_rhs AS l
				WHERE l.id = outer_id
			) AS s
		`).Scan(&shadowGot); err != nil {
			t.Fatalf("LATERAL inner alias shadowing outer BSON alias: %v", err)
		}
		if shadowGot != "from_inner" {
			t.Fatalf("LATERAL inner alias shadow got %q, want from_inner", shadowGot)
		}

		// 9. Autoreview 655726xxxx regressions (PRRT_kwDOWSOVKs7KXb5C, KXb5H, KXb5L):
		//    - Indexed raw-doc scan respects MaxMemoryBytes even when residual returns 0 rows.
		//    - Indexed foreign lookup reuses IncludeRawDoc without extra PrimaryDocsRead under exact MaxScanDocs.
		//    - Primary BSON binary field colliding with join alias returns []byte (not $binary object).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bson_raw_budget",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_tag", Field: "tag", ValueType: collections.IndexValueBSONOrderedV2},
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_raw_budget: %v", err)
		}
		brbCol, _ := mgr.OpenCollection("ar_bson_raw_budget")
		for i := 0; i < 4; i++ {
			raw, _ := bson.Marshal(bson.D{
				{Key: "id", Value: int64(i + 1)},
				{Key: "tag", Value: "big"},
				{Key: "pad", Value: strings.Repeat("z", 16<<10)},
			})
			_, _ = brbCol.Insert([]byte(fmt.Sprintf("b%d", i)), raw)
		}
		rawBudgetPlan, err := query.Compile(brbCol, mgr, query.QueryPlan{
			CollectionName: "ar_bson_raw_budget",
			Filter: query.And(
				query.Eq(query.Field("tag"), query.Lit(query.StringValue("big"))),
				query.Eq(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.id"))), query.Lit(query.Int64Value(9999))),
			),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxMemoryBytes: 24 << 10})
		if err != nil {
			t.Fatalf("compile rawBudgetPlan: %v", err)
		}
		// Broad index match with executor raw-doc residual rejecting every row streams
		// via VisitRowsWithIndexes without exhausting MaxMemoryBytes.
		if res0, err := rawBudgetPlan.Execute(context.Background()); err != nil || len(res0.Rows) != 0 {
			t.Fatalf("filtered-out indexed raw-doc scan under 24KiB got (rows=%d, err=%v), want (0, nil)", len(res0.Rows), err)
		}
		// Retaining all 4 large rows (~64KiB) under 24KiB must still fail with ErrMemoryLimitExceeded.
		rawRetainPlan, err := query.Compile(brbCol, mgr, query.QueryPlan{
			CollectionName: "ar_bson_raw_budget",
			Filter: query.And(
				query.Eq(query.Field("tag"), query.Lit(query.StringValue("big"))),
				query.IsNotNull(query.Call("JSON_EXTRACT", query.Field(query.PrimaryRawDocField), query.Lit(query.StringValue("$.id")))),
			),
			PostProject: []query.NamedExpr{
				{Name: "id", Expr: query.Field("id")},
				{Name: "pad", Expr: query.Field("pad")},
			},
		}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxMemoryBytes: 24 << 10})
		if err != nil {
			t.Fatalf("compile rawRetainPlan: %v", err)
		}
		if _, err := rawRetainPlan.Execute(context.Background()); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("retaining indexed raw-doc scan over MaxMemoryBytes err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Indexed foreign lookup needing raw BSON slot fits exact MaxScanDocs (no double read).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_lkp_raw_lhs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_lkp_raw_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_lkp_raw_rhs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_k", Field: "k", ValueType: collections.IndexValueBSONOrderedV2},
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_lkp_raw_rhs: %v", err)
		}
		lrlCol, _ := mgr.OpenCollection("ar_lkp_raw_lhs")
		lrrCol, _ := mgr.OpenCollection("ar_lkp_raw_rhs")
		_, _ = lrlCol.Insert([]byte("l1"), []byte(`{"id":1,"fk":"k1"}`))
		rawLRR, _ := bson.Marshal(bson.D{
			{Key: "k", Value: "k1"},
			{Key: "when", Value: bson.DateTime(dtMs)},
		})
		_, _ = lrrCol.Insert([]byte("r1"), rawLRR)
		exactScanDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxScanDocs(2))
		defer func() { _ = exactScanDB.Close() }()
		var gotLkpWhen int64
		if err := exactScanDB.QueryRow(`
			SELECT JSON_EXTRACT(r, '$.when')
			FROM ar_lkp_raw_lhs AS l
			JOIN ar_lkp_raw_rhs AS r ON l.fk = r.k
		`).Scan(&gotLkpWhen); err != nil {
			t.Fatalf("indexed lookup raw BSON slot (full obj) with exact MaxScanDocs=2 failed (double read?): %v", err)
		}
		if gotLkpWhen != dtMs {
			t.Fatalf("indexed lookup raw BSON slot got %d, want %d", gotLkpWhen, dtMs)
		}
		var gotLkpK string
		if err := exactScanDB.QueryRow(`
			SELECT r.k, JSON_EXTRACT(r, '$.when')
			FROM ar_lkp_raw_lhs AS l
			JOIN ar_lkp_raw_rhs AS r ON l.fk = r.k
		`).Scan(&gotLkpK, &gotLkpWhen); err != nil {
			t.Fatalf("indexed lookup raw BSON slot (projected) with exact MaxScanDocs=2 failed (double read?): %v", err)
		}
		if gotLkpK != "k1" || gotLkpWhen != dtMs {
			t.Fatalf("indexed lookup projected raw BSON slot got (%q, %d), want (k1, %d)", gotLkpK, gotLkpWhen, dtMs)
		}

		// Primary BSON binary field colliding with join alias returns []byte (matching non-collision read).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bin_col_lhs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bin_col_lhs: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_bin_col_rhs",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bin_col_rhs: %v", err)
		}
		bclCol, _ := mgr.OpenCollection("ar_bin_col_lhs")
		bcrCol, _ := mgr.OpenCollection("ar_bin_col_rhs")
		wantBytes := []byte{0xde, 0xad, 0xbe, 0xef}
		rawBCL, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "rhs", Value: bson.D{{Key: "payload", Value: bson.Binary{Subtype: 0x00, Data: wantBytes}}}},
		})
		_, _ = bclCol.Insert([]byte("b1"), rawBCL)
		_, _ = bcrCol.Insert([]byte("r1"), []byte(`{"id":1}`))
		var plainBin, collBin []byte
		if err := db.QueryRow(`SELECT public.rhs.payload FROM ar_bin_col_lhs AS public`).Scan(&plainBin); err != nil {
			t.Fatalf("plain BSON binary select: %v", err)
		}
		if err := db.QueryRow(`SELECT public.rhs.payload FROM ar_bin_col_lhs AS public JOIN ar_bin_col_rhs AS rhs ON public.id = rhs.id`).Scan(&collBin); err != nil {
			t.Fatalf("alias-collision BSON binary select: %v", err)
		}
		if !bytes.Equal(plainBin, wantBytes) || !bytes.Equal(collBin, wantBytes) {
			t.Fatalf("BSON binary field mismatch: plain=%x collision=%x want=%x", plainBin, collBin, wantBytes)
		}

		// 10. Autoreview 6557579590 regressions (PRRT_kwDOWSOVKs7KYCwl, KYCwp):
		//     - SQL SELECT on an indexed raw-doc route shares a single MaxMemoryBytes
		//       budget across raw docs and buffered result rows (does not double-budget
		//       through streamedRows).
		//     - QueryRowsWithIndexes enforces MaxRawDocBytes before allocating all
		//       remaining primary doc buffers.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "ar_sql_idx_raw_mem",
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatBSON,
			},
			Indexes: []collections.IndexDefinition{
				{Name: "idx_grp", Field: "grp", ValueType: collections.IndexValueBSONOrderedV2},
			},
		}); err != nil {
			t.Fatalf("CreateCollection ar_sql_idx_raw_mem: %v", err)
		}
		sirmCol, _ := mgr.OpenCollection("ar_sql_idx_raw_mem")
		var sirmRawTotal int64
		for i := 0; i < 4; i++ {
			raw, _ := bson.Marshal(bson.D{
				{Key: "id", Value: int64(i + 1)},
				{Key: "grp", Value: "g"},
				{Key: "ts", Value: bson.DateTime(1700000000000 + int64(i)*1000)},
				{Key: "pad", Value: strings.Repeat("M", 4096)},
			})
			sirmRawTotal += int64(len(raw))
			_, _ = sirmCol.Insert([]byte(fmt.Sprintf("m%02d", i)), raw)
		}
		// Reject oversized retained raw batch in QueryRowsWithIndexes.
		if _, qErr := sirmCol.QueryRowsWithIndexes(context.Background(), collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			IncludeRawDoc:  true,
			MaxRawDocBytes: sirmRawTotal / 2,
		}); !errors.Is(qErr, collections.ErrIndexedRawDocBudgetExceeded) {
			t.Fatalf("QueryRowsWithIndexes over MaxRawDocBytes err = %v, want ErrIndexedRawDocBudgetExceeded", qErr)
		}
		// ResidualFilter, Offset-only, and OrderBy+Offset+Limit must charge ONLY retained
		// page RawDocs against MaxRawDocBytes (not filtered-out or out-of-page rows).
		singleRowBudget := sirmRawTotal/4 + 256
		if rFilt, fErr := sirmCol.QueryRowsWithIndexes(context.Background(), collections.IndexedRowQueryRequest{
			Predicates:    []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields: []string{"id"},
			ResidualFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{{Field: "id", Op: collections.IndexPartialOpEq, Value: int64(4)}},
			},
			IncludeRawDoc:  true,
			MaxRawDocBytes: singleRowBudget,
		}); fErr != nil || len(rFilt.Rows) != 1 || len(rFilt.Rows[0].RawDoc) == 0 {
			t.Fatalf("QueryRowsWithIndexes ResidualFilter under 1-row budget got (rows=%d, err=%v), want 1 row with RawDoc", len(rFilt.Rows), fErr)
		}
		if rOff, oErr := sirmCol.QueryRowsWithIndexes(context.Background(), collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			Offset:         2,
			Limit:          1,
			IncludeRawDoc:  true,
			MaxRawDocBytes: singleRowBudget,
		}); oErr != nil || len(rOff.Rows) != 1 || len(rOff.Rows[0].RawDoc) == 0 {
			t.Fatalf("QueryRowsWithIndexes Offset+Limit under 1-row budget got (rows=%d, err=%v), want 1 row with RawDoc", len(rOff.Rows), oErr)
		}
		if rOrd, ordErr := sirmCol.QueryRowsWithIndexes(context.Background(), collections.IndexedRowQueryRequest{
			Predicates:     []collections.IndexedScalarPredicate{{IndexName: "idx_grp", Op: collections.IndexedPredicateEq, Value: "g"}},
			ProjectFields:  []string{"id"},
			OrderBy:        []collections.SortSpec{{Field: "id", Desc: true}},
			Offset:         1,
			Limit:          1,
			IncludeRawDoc:  true,
			MaxRawDocBytes: singleRowBudget,
		}); ordErr != nil || len(rOrd.Rows) != 1 || len(rOrd.Rows[0].RawDoc) == 0 || rOrd.Rows[0].Values[0].Int64 != 3 {
			t.Fatalf("QueryRowsWithIndexes OrderBy+Offset+Limit under 1-row budget got (rows=%+v, err=%v), want id=3 with RawDoc", rOrd.Rows, ordErr)
		}
		// SQL SELECT projecting pad twice alongside a raw-doc extraction exceeds budget
		// when output rows + live visitor raw doc share one MaxMemoryBytes budget.
		sirmMidBudget := sirmRawTotal + 1024
		sirmTightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(sirmMidBudget))
		defer func() { _ = sirmTightDB.Close() }()
		rows, rErr := sirmTightDB.Query(`
			SELECT id, pad, pad, JSON_EXTRACT(_doc, '$.ts.$date')
			FROM ar_sql_idx_raw_mem
			WHERE grp = 'g'
		`)
		if rErr == nil {
			for rows.Next() {
			}
			rErr = rows.Err()
			_ = rows.Close()
		}
		if !errors.Is(rErr, query.ErrMemoryLimitExceeded) {
			t.Fatalf("SQL indexed raw-doc SELECT under combined budget %d (rawTotal=%d) err = %v, want ErrMemoryLimitExceeded", sirmMidBudget, sirmRawTotal, rErr)
		}

		// 11. CodeRabbit c827ee40 regressions (PRRT_kwDOWSOVKs7KZF6M, KZF6W, KZF6a):
		//     - 3-level nested JSON_EXTRACT over BSON preserves DateTime $date wrapper
		//       and NULL short-circuiting.
		//     - UPDATE ... WHERE JSON_EXTRACT(_doc, ...) RETURNING id reserves the same
		//       raw-BSON demand in preflight and final reload (zero partial writes).
		//     - Schemaless UPDATE ... SET newval = ... RETURNING id reserves both
		//       query.Value headers in preflight so budget exhaustion leaves zero partial writes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_deep_bson_extract",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_deep_bson_extract: %v", err)
		}
		deepCol, _ := mgr.OpenCollection("ar_deep_bson_extract")
		deepRaw, err := bson.Marshal(bson.D{
			{Key: "a", Value: bson.D{
				{Key: "ts", Value: bson.DateTime(1700000000000)},
				{Key: "b", Value: bson.D{
					{Key: "ts", Value: bson.DateTime(1700000000000)},
				}},
			}},
		})
		if err != nil {
			t.Fatalf("marshal deepRaw: %v", err)
		}
		if _, err := deepCol.Insert([]byte("d1"), deepRaw); err != nil {
			t.Fatalf("insert deepRaw: %v", err)
		}
		var gotDeepDate string
		if err := db.QueryRow(`
			SELECT JSON_EXTRACT(JSON_EXTRACT(JSON_EXTRACT(_doc, '$.a'), '$.b'), '$.ts.$date')
			FROM ar_deep_bson_extract
		`).Scan(&gotDeepDate); err != nil {
			t.Fatalf("3-level nested BSON JSON_EXTRACT failed: %v", err)
		}
		if gotDeepDate != "2023-11-14T22:13:20Z" {
			t.Fatalf("3-level nested BSON JSON_EXTRACT got %q, want 2023-11-14T22:13:20Z", gotDeepDate)
		}
		var gotChainedScalarDate string
		if err := db.QueryRow(`
			SELECT JSON_EXTRACT(JSON_EXTRACT(JSON_EXTRACT(_doc, '$.a'), '$.ts'), '$.$date')
			FROM ar_deep_bson_extract
		`).Scan(&gotChainedScalarDate); err != nil {
			t.Fatalf("3-level container-selected DateTime JSON_EXTRACT failed: %v", err)
		}
		if gotChainedScalarDate != "2023-11-14T22:13:20Z" {
			t.Fatalf("3-level container-selected DateTime JSON_EXTRACT got %q, want 2023-11-14T22:13:20Z", gotChainedScalarDate)
		}
		var gotShortCircuit stdsql.NullString
		if err := db.QueryRow(`
			SELECT JSON_EXTRACT(JSON_EXTRACT(JSON_EXTRACT(_doc, '$.missing'), '$.ts'), CAST(1/0 AS TEXT))
			FROM ar_deep_bson_extract
		`).Scan(&gotShortCircuit); err != nil {
			t.Fatalf("3-level nested BSON NULL short-circuit failed: %v", err)
		}
		if gotShortCircuit.Valid {
			t.Fatalf("3-level nested BSON NULL short-circuit got %q, want NULL", gotShortCircuit.String)
		}

		// PRRT_kwDOWSOVKs7KZvOV: fused nested BSON JSON_EXTRACT preserves JSON
		// parsing of BSON Binary payloads at "$" and nested paths while keeping
		// explicit "$binary" wrapper traversal.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_bson_bin_extract",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_bson_bin_extract: %v", err)
		}
		binCol, _ := mgr.OpenCollection("ar_bson_bin_extract")
		binRaw, err := bson.Marshal(bson.D{
			{Key: "obj", Value: bson.D{
				{Key: "payload", Value: bson.Binary{Subtype: 0x00, Data: []byte(`{"k":1}`)}},
			}},
		})
		if err != nil {
			t.Fatalf("marshal binRaw: %v", err)
		}
		if _, err := binCol.Insert([]byte("b1"), binRaw); err != nil {
			t.Fatalf("insert binRaw: %v", err)
		}
		var fusedRootK, projRootK, fusedNestedK, projNestedK int64
		var binSubType string
		if err := db.QueryRow(`
			SELECT
				JSON_EXTRACT(JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj.payload'), '$'), '$.k'),
				JSON_EXTRACT(JSON_EXTRACT(sub.p, '$'), '$.k'),
				JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj'), '$.payload.k'),
				JSON_EXTRACT(sub.o, '$.payload.k'),
				JSON_EXTRACT(JSON_EXTRACT(_doc, '$.obj.payload'), '$.$binary.subType')
			FROM ar_bson_bin_extract,
			LATERAL (SELECT JSON_EXTRACT(_doc, '$.obj') AS o, JSON_EXTRACT(_doc, '$.obj.payload') AS p) AS sub
		`).Scan(&fusedRootK, &projRootK, &fusedNestedK, &projNestedK, &binSubType); err != nil {
			t.Fatalf("fused BSON binary JSON_EXTRACT query failed: %v", err)
		}
		if fusedRootK != 1 || projRootK != 1 || fusedNestedK != 1 || projNestedK != 1 || binSubType != "00" {
			t.Fatalf("BSON binary JSON_EXTRACT mismatch: fusedRootK=%d projRootK=%d fusedNestedK=%d projNestedK=%d subType=%q", fusedRootK, projRootK, fusedNestedK, projNestedK, binSubType)
		}

		// UPDATE RETURNING raw-BSON demand alignment (WHERE uses _doc, RETURNING only id).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_upd_ret_bson_align",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_upd_ret_bson_align: %v", err)
		}
		alignCol, _ := mgr.OpenCollection("ar_upd_ret_bson_align")
		alignRaw, _ := bson.Marshal(bson.D{
			{Key: "id", Value: int64(1)},
			{Key: "pad", Value: "old"},
		})
		if _, err := alignCol.Insert([]byte("a1"), alignRaw); err != nil {
			t.Fatalf("insert alignRaw: %v", err)
		}
		alignDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(143360))
		defer func() { _ = alignDB.Close() }()
		var gotAlignID int64
		if err := alignDB.QueryRow(`
			UPDATE ar_upd_ret_bson_align
			SET pad = REPEAT('x', 32768)
			WHERE JSON_EXTRACT(_doc, '$.id') = 1
			RETURNING id
		`).Scan(&gotAlignID); err != nil || gotAlignID != 1 {
			t.Fatalf("UPDATE RETURNING with WHERE _doc under 143360B got (id=%d, err=%v), want (1, nil)", gotAlignID, err)
		}
		// Reset and verify tighter budget fails in preflight with ZERO partial writes.
		if _, _, err := alignCol.Update([]byte("a1"), func([]byte) ([]byte, bool, error) { return alignRaw, true, nil }); err != nil {
			t.Fatalf("reset alignRaw: %v", err)
		}
		alignTooTightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(100000))
		defer func() { _ = alignTooTightDB.Close() }()
		if err := alignTooTightDB.QueryRow(`
			UPDATE ar_upd_ret_bson_align
			SET pad = REPEAT('x', 32768)
			WHERE JSON_EXTRACT(_doc, '$.id') = 1
			RETURNING id
		`).Scan(&gotAlignID); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("tight UPDATE RETURNING expected ErrMemoryLimitExceeded, got %v", err)
		}
		var padAfterFail string
		if err := db.QueryRow(`SELECT pad FROM ar_upd_ret_bson_align WHERE id = 1`).Scan(&padAfterFail); err != nil || padAfterFail != "old" {
			t.Fatalf("failed tight UPDATE RETURNING mutated pad=%q (err=%v), want untouched 'old'", padAfterFail, err)
		}

		// Schemaless UPDATE RETURNING adding a new field must reserve both query.Value
		// headers in preflight so budget exhaustion leaves zero partial writes.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_upd_ret_newfield",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_upd_ret_newfield: %v", err)
		}
		nfCol, _ := mgr.OpenCollection("ar_upd_ret_newfield")
		if _, err := nfCol.Insert([]byte("k"), []byte(`{"id":1}`)); err != nil {
			t.Fatalf("insert ar_upd_ret_newfield: %v", err)
		}
		for _, limit := range []int64{66300, 66340, 66380, 66420, 66460} {
			if _, _, err := nfCol.Update([]byte("k"), func([]byte) ([]byte, bool, error) { return []byte(`{"id":1}`), true, nil }); err != nil {
				t.Fatalf("reset ar_upd_ret_newfield: %v", err)
			}
			nfDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(limit))
			var retID int64
			uErr := nfDB.QueryRow(`
				UPDATE ar_upd_ret_newfield
				SET newval = REPEAT('x', 16384)
				WHERE _id = 'k'
				RETURNING id
			`).Scan(&retID)
			_ = nfDB.Close()
			if uErr != nil {
				if !errors.Is(uErr, query.ErrMemoryLimitExceeded) {
					t.Fatalf("limit=%d unexpected error: %v", limit, uErr)
				}
				var gotLen stdsql.NullInt64
				if err := db.QueryRow(`SELECT LENGTH(newval) FROM ar_upd_ret_newfield WHERE _id = 'k'`).Scan(&gotLen); err != nil {
					t.Fatalf("check untouched after limit=%d fail: %v", limit, err)
				}
				if gotLen.Valid {
					t.Fatalf("limit=%d failed with ErrMemoryLimitExceeded yet mutated newval (len=%d)!", limit, gotLen.Int64)
				}
			}
		}

		// PRRT_kwDOWSOVKs7KgrE5: Grouped BSON internal raw BSON slot must not collide
		// with SQL identifier `__treedb_primary_raw_bson_doc` in either regular or
		// transactional GROUP BY queries.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_grp_bson_slot_iso",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_grp_bson_slot_iso: %v", err)
		}
		gbCol, _ := mgr.OpenCollection("ar_grp_bson_slot_iso")
		wantBin := []byte{0xca, 0xfe, 0xba, 0xbe}
		rawGB1, _ := bson.Marshal(bson.D{
			{Key: "g", Value: "no_field"},
			{Key: "bin", Value: bson.Binary{Subtype: 0x00, Data: wantBin}},
		})
		rawGB2, _ := bson.Marshal(bson.D{
			{Key: "g", Value: "has_field"},
			{Key: "__treedb_primary_raw_bson_doc", Value: "user_value"},
			{Key: "bin", Value: bson.Binary{Subtype: 0x00, Data: wantBin}},
		})
		if _, err := gbCol.Insert([]byte("g1"), rawGB1); err != nil {
			t.Fatalf("insert g1: %v", err)
		}
		if _, err := gbCol.Insert([]byte("g2"), rawGB2); err != nil {
			t.Fatalf("insert g2: %v", err)
		}
		checkGroupedSlot := func(label string, queryFn func(string, ...any) (*stdsql.Rows, error)) {
			t.Helper()
			rows, err := queryFn(`
				SELECT g, __treedb_primary_raw_bson_doc, JSON_EXTRACT(_doc, '$.bin')
				FROM ar_grp_bson_slot_iso
				GROUP BY _doc, g, __treedb_primary_raw_bson_doc
				ORDER BY g
			`)
			if err != nil {
				t.Fatalf("%s grouped query: %v", label, err)
			}
			defer func() { _ = rows.Close() }()
			type rowRes struct {
				g   string
				old stdsql.NullString
				bin []byte
			}
			var got []rowRes
			for rows.Next() {
				var r rowRes
				if err := rows.Scan(&r.g, &r.old, &r.bin); err != nil {
					t.Fatalf("%s scan: %v", label, err)
				}
				got = append(got, r)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("%s rows.Err: %v", label, err)
			}
			if len(got) != 2 {
				t.Fatalf("%s got %d rows, want 2", label, len(got))
			}
			if got[0].g != "has_field" || !got[0].old.Valid || got[0].old.String != "user_value" || !bytes.Equal(got[0].bin, wantBin) {
				t.Fatalf("%s row0 = %+v, want (has_field, 'user_value', %x)", label, got[0], wantBin)
			}
			if got[1].g != "no_field" || got[1].old.Valid || !bytes.Equal(got[1].bin, wantBin) {
				t.Fatalf("%s row1 = %+v, want (no_field, NULL, %x)", label, got[1], wantBin)
			}
			// Also test selecting __treedb_primary_raw_bson_doc when NOT in GROUP BY:
			// it must behave identically to an ordinary missing SQL identifier and
			// NEVER bind to the hidden raw BSON aggregate slot.
			rows2, err := queryFn(`
				SELECT g, __treedb_primary_raw_bson_doc, nonexistent_ordinary_col, JSON_EXTRACT(_doc, '$.bin')
				FROM ar_grp_bson_slot_iso
				WHERE g = 'no_field'
				GROUP BY _doc, g
			`)
			if err == nil {
				defer func() { _ = rows2.Close() }()
				seen := 0
				for rows2.Next() {
					seen++
					var g string
					var old, ctrl any
					var bin []byte
					if err := rows2.Scan(&g, &old, &ctrl, &bin); err != nil {
						t.Fatalf("%s non-group scan: %v", label, err)
					}
					if fmt.Sprintf("%T:%v", old, old) != fmt.Sprintf("%T:%v", ctrl, ctrl) {
						t.Fatalf("%s non-group __treedb_primary_raw_bson_doc = %#v, want ordinary missing %#v (must not bind hidden BSON slot)", label, old, ctrl)
					}
					if _, isBytes := old.([]byte); isBytes {
						t.Fatalf("%s non-group __treedb_primary_raw_bson_doc leaked raw bytes %x", label, old)
					}
					if !bytes.Equal(bin, wantBin) {
						t.Fatalf("%s non-group bin = %x, want %x", label, bin, wantBin)
					}
				}
				if seen != 1 {
					t.Fatalf("%s non-group rows = %d, want 1", label, seen)
				}
			}
		}
		checkGroupedSlot("regular", db.Query)
		txGB, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin txGB: %v", err)
		}
		checkGroupedSlot("tx", txGB.Query)
		if err := txGB.Commit(); err != nil {
			t.Fatalf("Commit txGB: %v", err)
		}
	})

	t.Run("schema_qualified_whole_doc_vs_nested_field_and_join_shadowing", func(t *testing.T) {
		// PRRT_kwDOWSOVKs7KifID: JSON_EXTRACT(app.items, '$.name') FROM app.items
		// targets the whole primary document, whereas on another table it targets
		// the nested field `app.items`, and JOIN alias `app` shadows the prefix.
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "app.items",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection app.items: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_nested_other",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_nested_other: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar_join_rhs",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar_join_rhs: %v", err)
		}
		appCol, _ := mgr.OpenCollection("app.items")
		otherCol, _ := mgr.OpenCollection("ar_nested_other")
		rhsCol, _ := mgr.OpenCollection("ar_join_rhs")
		if _, err := appCol.Insert([]byte("a1"), []byte(`{"id":"k1","name":"whole_doc_alice"}`)); err != nil {
			t.Fatalf("Insert app.items: %v", err)
		}
		if _, err := otherCol.Insert([]byte("o1"), []byte(`{"id":"k1","app":{"items":{"name":"nested_bob"}}}`)); err != nil {
			t.Fatalf("Insert ar_nested_other: %v", err)
		}
		if _, err := rhsCol.Insert([]byte("r1"), []byte(`{"id":"k1","items":{"name":"joined_carol"}}`)); err != nil {
			t.Fatalf("Insert ar_join_rhs: %v", err)
		}

		var gotWhole string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(app.items, '$.name') FROM app.items`).Scan(&gotWhole); err != nil {
			t.Fatalf("schema-qualified whole-doc query: %v", err)
		}
		if gotWhole != "whole_doc_alice" {
			t.Fatalf("JSON_EXTRACT(app.items, '$.name') FROM app.items = %q, want whole_doc_alice", gotWhole)
		}

		var gotNested string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(app.items, '$.name') FROM ar_nested_other`).Scan(&gotNested); err != nil {
			t.Fatalf("nested field app.items query: %v", err)
		}
		if gotNested != "nested_bob" {
			t.Fatalf("JSON_EXTRACT(app.items, '$.name') FROM ar_nested_other = %q, want nested_bob", gotNested)
		}

		var gotJoin string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(app.items, '$.name') FROM app.items AS t JOIN ar_join_rhs AS app ON t.id = app.id`).Scan(&gotJoin); err != nil {
			t.Fatalf("join-shadowed app.items query: %v", err)
		}
		if gotJoin != "joined_carol" {
			t.Fatalf("join-shadowed JSON_EXTRACT(app.items, '$.name') = %q, want joined_carol", gotJoin)
		}
	})

	t.Run("autoreview_6564456008_bson_objectid_writeback_and_schema_qualified_window_binary", func(t *testing.T) {
		// 1. PRRT_kwDOWSOVKs7Kkf28: Static JSON_EXTRACT(_doc, '$.oid') preserves
		//    native ObjectID on BSON write-back (not embedded {"$oid":...} doc),
		//    while literal {"$oid":...} stays an embedded document.
		for _, name := range []string{"ar65644_oid_src", "ar65644_oid_dst"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    name,
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			}); err != nil {
				t.Fatalf("CreateCollection %s: %v", name, err)
			}
		}
		srcCol, _ := mgr.OpenCollection("ar65644_oid_src")
		dstCol, _ := mgr.OpenCollection("ar65644_oid_dst")
		wantOID := bson.NewObjectID()
		wantBin := bson.Binary{Subtype: 0x80, Data: []byte{0xCA, 0xFE, 0xBA, 0xBE}}
		rawSrc, err := bson.Marshal(bson.D{
			{Key: "oid", Value: wantOID},
			{Key: "lit_oid", Value: bson.D{{Key: "$oid", Value: wantOID.Hex()}}},
			{Key: "bin", Value: wantBin},
		})
		if err != nil {
			t.Fatalf("bson.Marshal rawSrc: %v", err)
		}
		if _, err := srcCol.Insert([]byte("s1"), rawSrc); err != nil {
			t.Fatalf("Insert rawSrc: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar65644_oid_dst (_id, oid, lit_oid) SELECT 'd1', JSON_EXTRACT(_doc, '$.oid'), JSON_EXTRACT(_doc, '$.lit_oid') FROM ar65644_oid_src`); err != nil {
			t.Fatalf("INSERT SELECT ObjectID write-back: %v", err)
		}
		dstDoc, err := dstCol.Get([]byte("d1"))
		if err != nil || len(dstDoc) == 0 {
			t.Fatalf("dstCol.Get(d1) = (len=%d, err=%v)", len(dstDoc), err)
		}
		oidRaw := bson.Raw(dstDoc).Lookup("oid")
		if oidRaw.Type != bson.TypeObjectID {
			t.Fatalf("written-back oid BSON type = %v, want TypeObjectID", oidRaw.Type)
		}
		if gotOID, ok := oidRaw.ObjectIDOK(); !ok || gotOID != wantOID {
			t.Fatalf("written-back oid = (%v, %v), want %v", gotOID, ok, wantOID)
		}
		litRaw := bson.Raw(dstDoc).Lookup("lit_oid")
		if litRaw.Type != bson.TypeEmbeddedDocument {
			t.Fatalf("written-back literal $oid BSON type = %v, want TypeEmbeddedDocument", litRaw.Type)
		}

		// 2. PRRT_kwDOWSOVKs7Kkf3J: Streaming vs in-memory window parity for
		//    schema-qualified JSON_EXTRACT(public.t, '$.bin') with nonzero BSON binary subtype.
		var streamBin, winBin []byte
		if err := db.QueryRow(`SELECT JSON_EXTRACT(public.ar65644_oid_src, '$.bin') FROM public.ar65644_oid_src`).Scan(&streamBin); err != nil {
			t.Fatalf("streaming JSON_EXTRACT(public.t, '$.bin'): %v", err)
		}
		var rn int
		if err := db.QueryRow(`SELECT JSON_EXTRACT(public.ar65644_oid_src, '$.bin'), ROW_NUMBER() OVER () FROM public.ar65644_oid_src`).Scan(&winBin, &rn); err != nil {
			t.Fatalf("window JSON_EXTRACT(public.t, '$.bin'): %v", err)
		}
		if !bytes.Equal(streamBin, wantBin.Data) || !bytes.Equal(winBin, wantBin.Data) {
			t.Fatalf("schema-qualified BSON binary parity stream=%x win=%x, want %x", streamBin, winBin, wantBin.Data)
		}
		// Also verify BSON write-back from window query preserves binary subtype 0x80!
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar65644_bin_dst",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar65644_bin_dst: %v", err)
		}
		if _, err := db.Exec(`INSERT INTO ar65644_bin_dst (_id, bin, rn) SELECT 'b1', JSON_EXTRACT(public.ar65644_oid_src, '$.bin'), ROW_NUMBER() OVER () FROM public.ar65644_oid_src`); err != nil {
			t.Fatalf("window INSERT SELECT BSON binary: %v", err)
		}
		binDstCol, _ := mgr.OpenCollection("ar65644_bin_dst")
		binDstDoc, err := binDstCol.Get([]byte("b1"))
		if err != nil || len(binDstDoc) == 0 {
			t.Fatalf("binDstCol.Get(b1) = (len=%d, err=%v)", len(binDstDoc), err)
		}
		binVal := bson.Raw(binDstDoc).Lookup("bin")
		if sub, data, ok := binVal.BinaryOK(); !ok || sub != wantBin.Subtype || !bytes.Equal(data, wantBin.Data) {
			t.Fatalf("window written-back BSON binary = (ok=%v, sub=0x%x, data=%x), want (true, 0x%x, %x)", ok, sub, data, wantBin.Subtype, wantBin.Data)
		}

		// 3. PRRT_kwDOWSOVKs7KoTij: Mixed JSON_EXTRACT + SQL arrow on native
		//    BSON ObjectID (`JSON_EXTRACT(_doc, '$.oid') ->> '$oid'`) returns hex.
		var mixedOidHex string
		if err := db.QueryRow(`SELECT JSON_EXTRACT(_doc, '$.oid') ->> '$oid' FROM ar65644_oid_src`).Scan(&mixedOidHex); err != nil {
			t.Fatalf("JSON_EXTRACT(_doc, '$.oid') ->> '$oid': %v", err)
		}
		if mixedOidHex != wantOID.Hex() {
			t.Fatalf("JSON_EXTRACT(_doc, '$.oid') ->> '$oid' = %q, want %q", mixedOidHex, wantOID.Hex())
		}

		// 4. PRRT_kwDOWSOVKs7KoTiZ: Chained JSON arrows preserve combined
		//    field+index (`-> 'items[0]'`), separate `-> 'items' -> '[0]'`, and
		//    literal bracket-shaped object keys (`{"items[0]": ...}`).
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "ar656655_bracket_arrows",
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			t.Fatalf("CreateCollection ar656655_bracket_arrows: %v", err)
		}
		brCol, _ := mgr.OpenCollection("ar656655_bracket_arrows")
		if _, err := brCol.Insert([]byte("arr_row"), []byte(`{"id":1,"payload":{"items":[{"name":"from_array"}]}}`)); err != nil {
			t.Fatalf("insert arr_row: %v", err)
		}
		if _, err := brCol.Insert([]byte("lit_row"), []byte(`{"id":2,"payload":{"items[0]":{"name":"from_literal"}}}`)); err != nil {
			t.Fatalf("insert lit_row: %v", err)
		}
		if _, err := brCol.Insert([]byte("top_arr"), []byte(`{"id":3,"items":[{"name":"top_array"}]}`)); err != nil {
			t.Fatalf("insert top_arr: %v", err)
		}
		if _, err := brCol.Insert([]byte("esc_arr"), []byte(`{"id":4,"payload":{"a\"b":[7]}}`)); err != nil {
			t.Fatalf("insert esc_arr: %v", err)
		}
		var combinedArr, splitArr, literalKey, topCombined string
		if err := db.QueryRow(`SELECT _doc -> 'payload' -> 'items[0]' ->> 'name', _doc -> 'payload' -> 'items' -> '[0]' ->> 'name' FROM ar656655_bracket_arrows WHERE id = 1`).Scan(&combinedArr, &splitArr); err != nil {
			t.Fatalf("arrow array indexing: %v", err)
		}
		if combinedArr != "from_array" || splitArr != "from_array" {
			t.Fatalf("arrow array indexing got combined=%q split=%q, want from_array", combinedArr, splitArr)
		}
		if err := db.QueryRow(`SELECT _doc -> 'payload' -> 'items[0]' ->> 'name' FROM ar656655_bracket_arrows WHERE id = 2`).Scan(&literalKey); err != nil {
			t.Fatalf("arrow literal bracket key: %v", err)
		}
		if literalKey != "from_literal" {
			t.Fatalf("arrow literal bracket key got %q, want from_literal", literalKey)
		}
		if err := db.QueryRow(`SELECT _doc -> 'items[0]' ->> 'name' FROM ar656655_bracket_arrows WHERE id = 3`).Scan(&topCombined); err != nil {
			t.Fatalf("top-level arrow combined bracket key: %v", err)
		}
		if topCombined != "top_array" {
			t.Fatalf("top-level arrow combined bracket key got %q, want top_array", topCombined)
		}
		var escArrElem int
		if err := db.QueryRow(`SELECT _doc -> 'payload' ->> 'a"b[0]' FROM ar656655_bracket_arrows WHERE id = 4`).Scan(&escArrElem); err != nil {
			t.Fatalf("escaped key combined bracket indexing: %v", err)
		}
		if escArrElem != 7 {
			t.Fatalf("escaped key combined bracket indexing got %d, want 7", escArrElem)
		}
	})
}
