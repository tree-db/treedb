package sql

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func openDocEncodeTestManager(t testing.TB) (*collections.CollectionManager, func()) {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open WAL owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	return mgr, func() {
		_ = mgr.Close()
		_ = owner.Close()
	}
}

func docEncodeAllFormats() []collections.DocumentFormat {
	return []collections.DocumentFormat{
		collections.DocumentFormatTemplateV1,
		collections.DocumentFormatJSON,
		collections.DocumentFormatBSON,
	}
}

func decodeBSONDocMap(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var got map[string]any
	if err := bson.Unmarshal(raw, &got); err != nil {
		t.Fatalf("bson.Unmarshal: %v", err)
	}
	return got
}

func assertBSONValuesEqual(t *testing.T, label string, got, want any) {
	t.Helper()
	switch w := want.(type) {
	case float64:
		g, ok := got.(float64)
		if !ok {
			t.Fatalf("%s: got %T (%v), want float64 (%v)", label, got, got, w)
		}
		if math.IsNaN(w) {
			if !math.IsNaN(g) {
				t.Fatalf("%s: got %v, want NaN", label, g)
			}
			return
		}
		if math.Float64bits(g) != math.Float64bits(w) {
			t.Fatalf("%s: got float64 %v (0x%x), want %v (0x%x)", label, g, math.Float64bits(g), w, math.Float64bits(w))
		}
	case bson.Decimal128:
		g, ok := got.(bson.Decimal128)
		if !ok || g != w {
			t.Fatalf("%s: got %T (%v), want Decimal128 (%v)", label, got, got, w)
		}
	case bson.Binary:
		g, ok := got.(bson.Binary)
		if !ok || g.Subtype != w.Subtype || !bytes.Equal(g.Data, w.Data) {
			t.Fatalf("%s: got %T (%+v), want Binary (%+v)", label, got, got, w)
		}
	case bson.D:
		g, ok := got.(bson.D)
		if !ok || len(g) != len(w) {
			t.Fatalf("%s: got %T (%#v), want bson.D (%#v)", label, got, got, w)
		}
		gm := make(map[string]any, len(g))
		for _, e := range g {
			gm[e.Key] = e.Value
		}
		for _, e := range w {
			gv, exists := gm[e.Key]
			if !exists {
				t.Fatalf("%s: missing key %q in got %#v", label, e.Key, g)
			}
			assertBSONValuesEqual(t, label+"."+e.Key, gv, e.Value)
		}
	case bson.A:
		g, ok := got.(bson.A)
		if !ok || len(g) != len(w) {
			t.Fatalf("%s: got %T (%#v), want bson.A (%#v)", label, got, got, w)
		}
		for i := range w {
			assertBSONValuesEqual(t, label, g[i], w[i])
		}
	default:
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %T (%#v), want %T (%#v)", label, got, got, want, want)
		}
	}
}

func TestDocConstraintsDirectEncodeCellParity(t *testing.T) {
	negZero := math.Copysign(0, -1)
	negZero32 := float32(math.Copysign(0, -1))
	cols := []struct {
		name string
		def  collections.RowColumnDef
		rv   collections.RowValue
	}{
		{"null_int", collections.RowColumnDef{Name: "c", Type: collections.RowColInt64, Nullable: true}, collections.RowNull()},
		{"int_zero", collections.RowColumnDef{Name: "c", Type: collections.RowColInt64}, collections.RowInt64(0)},
		{"int_min", collections.RowColumnDef{Name: "c", Type: collections.RowColInt64}, collections.RowInt64(math.MinInt64)},
		{"int_max", collections.RowColumnDef{Name: "c", Type: collections.RowColInt64}, collections.RowInt64(math.MaxInt64)},
		{"uint_zero", collections.RowColumnDef{Name: "c", Type: collections.RowColUint64}, collections.RowUint64(0)},
		{"uint_max_i64", collections.RowColumnDef{Name: "c", Type: collections.RowColUint64}, collections.RowUint64(math.MaxInt64)},
		{"uint_over_i64", collections.RowColumnDef{Name: "c", Type: collections.RowColUint64}, collections.RowUint64(math.MaxInt64 + 1)},
		{"uint_max", collections.RowColumnDef{Name: "c", Type: collections.RowColUint64}, collections.RowUint64(math.MaxUint64)},
		{"f64_zero", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(0)},
		{"f64_neg_zero", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(negZero)},
		{"f64_small_exp", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(1e-7)},
		{"f64_small_fixed", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(1e-6)},
		{"f64_large_fixed", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(1e20)},
		{"f64_large_exp", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(1e21)},
		{"f64_max", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(math.MaxFloat64)},
		{"f64_tiny", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat64}, collections.RowFloat64(math.SmallestNonzeroFloat64)},
		{"bool_true", collections.RowColumnDef{Name: "c", Type: collections.RowColBool}, collections.RowBool(true)},
		{"bool_false", collections.RowColumnDef{Name: "c", Type: collections.RowColBool}, collections.RowBool(false)},
		{"str_plain", collections.RowColumnDef{Name: "c", Type: collections.RowColString}, collections.RowString("hello world")},
		{"str_html_ctrl", collections.RowColumnDef{Name: "c", Type: collections.RowColString}, collections.RowString("<tag>&\"q\"\\\n\r\t\b\f\x00\x1f\x7f\u2028\u2029")},
		{"str_bad_utf8", collections.RowColumnDef{Name: "c", Type: collections.RowColString}, collections.RowString("a\xffb\xc0\xafc\xf0\x28\x8c\xbc")},
		{"bytes_nil", collections.RowColumnDef{Name: "c", Type: collections.RowColBytes}, collections.RowBytes(nil)},
		{"bytes_empty", collections.RowColumnDef{Name: "c", Type: collections.RowColBytes}, collections.RowBytes([]byte{})},
		{"bytes_data", collections.RowColumnDef{Name: "c", Type: collections.RowColBytes}, collections.RowBytes([]byte{0x00, 0x01, 0x7f, 0xff})},
		{"json_null", collections.RowColumnDef{Name: "c", Type: collections.RowColJSON, Nullable: true}, collections.RowJSON([]byte("null"))},
		{"json_obj", collections.RowColumnDef{Name: "c", Type: collections.RowColJSON}, collections.RowJSON([]byte(`{"z":1,"a":"<x>&y","n":1.5,"b":true,"arr":[1,2.5,null,"ok"]}`))},
		{"json_str_fallback", collections.RowColumnDef{Name: "c", Type: collections.RowColJSON}, collections.RowValue{String: `{"k":42}`}},
		{"vec_vals", collections.RowColumnDef{Name: "c", Type: collections.RowColFloat32Vector}, collections.RowFloat32Vector([]float32{negZero32, 0.25, 1e-7, 1e21})},
	}

	for _, tc := range cols {
		t.Run(tc.name, func(t *testing.T) {
			for _, format := range docEncodeAllFormats() {
				gv, err := rowValueToDocGoValue(tc.def, tc.rv, format)
				if err != nil {
					t.Fatalf("format=%s legacy rowValueToDocGoValue: %v", format, err)
				}
				want, err := encodeMapForFormat(map[string]any{tc.def.Name: gv}, format)
				if err != nil {
					t.Fatalf("format=%s legacy encodeMapForFormat: %v", format, err)
				}
				if format == collections.DocumentFormatBSON {
					idx, b := bsoncore.AppendDocumentStart(nil)
					b, err = appendDocCellBSON(b, tc.def.Name, tc.def, tc.rv)
					if err != nil {
						t.Fatalf("format=%s appendDocCellBSON: %v", format, err)
					}
					b, err = bsoncore.AppendDocumentEnd(b, idx)
					if err != nil {
						t.Fatalf("format=%s AppendDocumentEnd: %v", format, err)
					}
					gotMap := decodeBSONDocMap(t, b)
					wantMap := decodeBSONDocMap(t, want)
					if len(gotMap) != len(wantMap) {
						t.Fatalf("format=%s bson len mismatch: got=%v want=%v", format, gotMap, wantMap)
					}
					for k, wv := range wantMap {
						assertBSONValuesEqual(t, tc.name+"."+k, gotMap[k], wv)
					}
				} else {
					var b []byte
					b = append(b, '{')
					b = appendRowSchemaJSONString(b, tc.def.Name)
					b = append(b, ':')
					b, err = appendDocCellJSON(b, tc.def, tc.rv)
					if err != nil {
						t.Fatalf("format=%s appendDocCellJSON: %v", format, err)
					}
					b = append(b, '}')
					if !bytes.Equal(normalizeInvalidUTF8JSONEscapeSQL(b), normalizeInvalidUTF8JSONEscapeSQL(want)) {
						t.Fatalf("format=%s JSON mismatch:\n got: %s\nwant: %s", format, b, want)
					}
				}
			}
		})
	}

	// Verify NaN / Inf rejection in JSON and acceptance in BSON.
	for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		def := collections.RowColumnDef{Name: "f", Type: collections.RowColFloat64}
		rv := collections.RowFloat64(f)
		if _, err := appendDocCellJSON(nil, def, rv); err == nil {
			t.Fatalf("expected JSON error for float64(%v)", f)
		}
		idx, b := bsoncore.AppendDocumentStart(nil)
		b, err := appendDocCellBSON(b, "f", def, rv)
		if err != nil {
			t.Fatalf("unexpected BSON error for float64(%v): %v", f, err)
		}
		b, err = bsoncore.AppendDocumentEnd(b, idx)
		if err != nil {
			t.Fatalf("AppendDocumentEnd: %v", err)
		}
		got := decodeBSONDocMap(t, b)["f"]
		assertBSONValuesEqual(t, "bson_nonfinite", got, f)
	}

	// Verify empty float32_vector and invalid JSON rejection across all formats.
	emptyVecDef := collections.RowColumnDef{Name: "v", Type: collections.RowColFloat32Vector}
	if _, err := appendDocCellJSON(nil, emptyVecDef, collections.RowFloat32Vector(nil)); err == nil {
		t.Fatal("expected JSON error for empty float32_vector")
	}
	if _, err := appendDocCellBSON(nil, "v", emptyVecDef, collections.RowFloat32Vector([]float32{})); err == nil {
		t.Fatal("expected BSON error for empty float32_vector")
	}
	badJSONDef := collections.RowColumnDef{Name: "j", Type: collections.RowColJSON}
	if _, err := appendDocCellJSON(nil, badJSONDef, collections.RowJSON([]byte(""))); err == nil {
		t.Fatal("expected JSON error for empty JSON payload")
	}
	if _, err := appendDocCellBSON(nil, "j", badJSONDef, collections.RowJSON([]byte("{bad"))); err == nil {
		t.Fatal("expected BSON error for invalid JSON payload")
	}
	if _, err := appendDocCellBSON(nil, "j", badJSONDef, collections.RowJSON([]byte("9223372036854775808"))); err == nil {
		t.Fatal("expected BSON error for JSON integer > MaxInt64")
	}
}

func TestDocConstraintsDirectEncodePrepareParity(t *testing.T) {
	ctx := context.Background()
	for _, format := range docEncodeAllFormats() {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openDocEncodeTestManager(t)
			defer cleanup()

			dc := &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, AutoIncrement: true, NotNull: true},
					{Name: "uid", Type: collections.RowColUint64, DeclaredType: "BIGINT UNSIGNED", NotNull: true},
					{Name: "s", Type: collections.RowColInt64, DeclaredType: "SMALLINT", DefaultExpr: "7"},
					{Name: "ts", Type: collections.RowColString, DeclaredType: "TIMESTAMP"},
					{Name: "tag<>&", Type: collections.RowColString, DeclaredType: "TEXT"},
					{Name: "payload", Type: collections.RowColBytes, DeclaredType: "BYTEA"},
					{Name: "meta", Type: collections.RowColJSON, DeclaredType: "JSONB", NotNull: true},
					{Name: "opt", Type: collections.RowColString, DeclaredType: "TEXT"},
				},
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: "items",
				Options: collections.CollectionOptions{
					Engine:              "document",
					DocumentFormat:      format,
					DocumentConstraints: dc,
				},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// 1. Multi-row direct insert with AutoIncrement, DEFAULT, CURRENT_TIMESTAMP,
			// escaped column name, uint64 > MaxInt64, bytes, JSON, and trailing omitted nullable.
			stmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"uid", "s", "ts", "tag<>&", "payload", "meta", "opt"},
				ColumnsQuoted: []bool{true, true, true, true, true, true, true},
				Rows: [][]Expr{
					{
						&LiteralExpr{Val: query.Uint64Value(uint64(math.MaxInt64) + 5)},
						&IdentExpr{Parts: []string{"DEFAULT"}},
						&IdentExpr{Parts: []string{"CURRENT_TIMESTAMP"}},
						&LiteralExpr{Val: query.StringValue("<hi>&\"ok\"")},
						&LiteralExpr{Val: query.BytesValue([]byte{1, 2, 3})},
						&LiteralExpr{Val: query.StringValue(`{"b":2,"a":1}`)},
						&LiteralExpr{Val: query.StringValue("row1")},
					},
					{
						&LiteralExpr{Val: query.Uint64Value(42)},
						&LiteralExpr{Val: query.Int64Value(9)},
						&IdentExpr{Parts: []string{"CURRENT_TIMESTAMP"}},
						&LiteralExpr{Val: query.StringValue("a\xffb\b\f")},
						&LiteralExpr{Val: query.BytesValue([]byte{})},
						&LiteralExpr{Val: query.StringValue(`[1,true,"<z>"]`)},
						// omit opt -> trailing nullable emitted as null
					},
				},
			}
			ids, docs, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, stmt, nil, format, -1)
			if err != nil {
				t.Fatalf("prepareInsertDocsWithConstraints: %v", err)
			}
			if len(ids) != 2 || len(docs) != 2 {
				t.Fatalf("got %d ids / %d docs, want 2", len(ids), len(docs))
			}

			if format == collections.DocumentFormatBSON {
				m0 := decodeBSONDocMap(t, docs[0])
				m1 := decodeBSONDocMap(t, docs[1])
				if m0["_id"] != string(ids[0]) || m1["_id"] != string(ids[1]) {
					t.Fatalf("BSON _id mismatch: m0=%v id0=%q m1=%v id1=%q", m0["_id"], ids[0], m1["_id"], ids[1])
				}
				wantD, _ := bson.ParseDecimal128("9223372036854775812")
				assertBSONValuesEqual(t, "m0.uid", m0["uid"], wantD)
				assertBSONValuesEqual(t, "m1.uid", m1["uid"], int64(42))
				assertBSONValuesEqual(t, "m0.s", m0["s"], int64(7))
				assertBSONValuesEqual(t, "m0.payload", m0["payload"], bson.Binary{Subtype: 0x00, Data: []byte{1, 2, 3}})
				assertBSONValuesEqual(t, "m1.payload", m1["payload"], bson.Binary{Subtype: 0x00, Data: []byte{}})
				if m0["ts"] == "" || m0["ts"] != m1["ts"] {
					t.Fatalf("statement CURRENT_TIMESTAMP mismatch: %q vs %q", m0["ts"], m1["ts"])
				}
				if _, exists := m1["opt"]; !exists || m1["opt"] != nil {
					t.Fatalf("trailing nullable opt should be explicit null, got %#v (exists=%v)", m1["opt"], exists)
				}
			} else {
				var m0, m1 map[string]any
				if err := json.Unmarshal(docs[0], &m0); err != nil {
					t.Fatalf("unmarshal doc0: %v (%s)", err, docs[0])
				}
				if err := json.Unmarshal(docs[1], &m1); err != nil {
					t.Fatalf("unmarshal doc1: %v (%s)", err, docs[1])
				}
				if _, hasID := m0["_id"]; hasID {
					t.Fatalf("JSON/template-v1 must omit _id, got %s", docs[0])
				}
				if !strings.Contains(string(docs[0]), `"uid":9223372036854775812`) {
					t.Fatalf("expected exact uint64 digits, got %s", docs[0])
				}
				if !strings.Contains(string(docs[0]), `"tag\u003c\u003e\u0026":"\u003chi\u003e\u0026\"ok\""`) {
					t.Fatalf("expected HTML-escaped key and value, got %s", docs[0])
				}
				if !strings.Contains(string(docs[1]), `"tag\u003c\u003e\u0026":"a\ufffdb\b\f"`) {
					t.Fatalf("expected encoding/json escaping for invalid UTF-8/\\b/\\f, got %s", docs[1])
				}
				if m0["ts"] == "" || m0["ts"] != m1["ts"] {
					t.Fatalf("statement CURRENT_TIMESTAMP mismatch: %q vs %q", m0["ts"], m1["ts"])
				}
				if _, exists := m1["opt"]; !exists || m1["opt"] != nil {
					t.Fatalf("trailing nullable opt should be explicit null, got %#v (exists=%v)", m1["opt"], exists)
				}
			}

			// 2. Explicit _id conflict vs PK column.
			conflictStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"_id", "id", "uid", "meta"},
				ColumnsQuoted: []bool{true, true, true, true},
				Rows: [][]Expr{{
					&LiteralExpr{Val: query.StringValue("wrong-id")},
					&LiteralExpr{Val: query.Int64Value(50)},
					&LiteralExpr{Val: query.Uint64Value(1)},
					&LiteralExpr{Val: query.StringValue(`{}`)},
				}},
			}
			if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, conflictStmt, nil, format, 0); err == nil || !strings.Contains(err.Error(), "conflicts with PRIMARY KEY") {
				t.Fatalf("expected explicit _id conflict error, got %v", err)
			}

			// 3. observeSerialValue / nextSerialValue ordering after explicit id=50.
			obsStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"id", "uid", "meta"},
				ColumnsQuoted: []bool{true, true, true},
				Rows: [][]Expr{
					{&LiteralExpr{Val: query.Int64Value(50)}, &LiteralExpr{Val: query.Uint64Value(1)}, &LiteralExpr{Val: query.StringValue(`{}`)}},
				},
			}
			if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, obsStmt, nil, format, -1); err != nil {
				t.Fatalf("explicit id insert: %v", err)
			}
			nextStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"uid", "meta"},
				ColumnsQuoted: []bool{true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Uint64Value(2)}, &LiteralExpr{Val: query.StringValue(`{}`)}}},
			}
			nextIDs, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, nextStmt, nil, format, -1)
			if err != nil {
				t.Fatalf("next auto id insert: %v", err)
			}
			wantNextID, err := collections.EncodeRowPrimaryKeyID(dc.Columns[0].ToRowColumnDef(), collections.RowInt64(51))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(51): %v", err)
			}
			if !bytes.Equal(nextIDs[0], wantNextID) {
				t.Fatalf("expected next serial ID %q after observing 50, got %q", string(wantNextID), string(nextIDs[0]))
			}

			// 4. SMALLINT width bounds violation.
			smallStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"uid", "s", "meta"},
				ColumnsQuoted: []bool{true, true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Uint64Value(1)}, &LiteralExpr{Val: query.Int64Value(40000)}, &LiteralExpr{Val: query.StringValue(`{}`)}}},
			}
			if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, smallStmt, nil, format, -1); err == nil {
				t.Fatal("expected SMALLINT range error")
			}

			// 5. JSON "null" NOT NULL check.
			nullJSONStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"uid", "meta"},
				ColumnsQuoted: []bool{true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Uint64Value(1)}, &LiteralExpr{Val: query.StringValue("null")}}},
			}
			if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, nullJSONStmt, nil, format, -1); err == nil {
				t.Fatal("expected NOT NULL error for JSON 'null'")
			}

			// 6. Fallback path: undeclared column (di < 0) and nested JSON path.
			fallbackStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"uid", "meta.k", "extra_col"},
				ColumnsQuoted: []bool{true, true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Uint64Value(1)}, &LiteralExpr{Val: query.StringValue("v")}, &LiteralExpr{Val: query.Int64Value(99)}}},
			}
			_, fbDocs, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, fallbackStmt, nil, format, -1)
			if err != nil {
				t.Fatalf("fallback nested/extra insert: %v", err)
			}
			if format == collections.DocumentFormatBSON {
				var decoded struct {
					Meta  map[string]any `bson:"meta"`
					Extra int64          `bson:"extra_col"`
				}
				if err := bson.Unmarshal(fbDocs[0], &decoded); err != nil {
					t.Fatalf("unmarshal fallback bson: %v", err)
				}
				if decoded.Meta["k"] != "v" || decoded.Extra != 99 {
					t.Fatalf("fallback bson mismatch: %+v", decoded)
				}
			} else if !strings.Contains(string(fbDocs[0]), `"extra_col":99`) || !strings.Contains(string(fbDocs[0]), `"meta":{"k":"v"}`) {
				t.Fatalf("fallback json mismatch: %s", fbDocs[0])
			}
			// Short row with nestedProvided but not nestedAssigned triggers 23502 on NOT NULL json col.
			shortNestedStmt := &InsertStmt{
				Table:         "items",
				Columns:       []string{"uid", "meta.k"},
				ColumnsQuoted: []bool{true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Uint64Value(1)}}},
			}
			if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, shortNestedStmt, nil, format, -1); err == nil {
				t.Fatal("expected NOT NULL error for short nested path row on NOT NULL json col")
			}

			// 7. No-PK table: explicit _id vs nextAutoRowID() and _id omitted from JSON / injected in BSON.
			dcNoPK := &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "a", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "nopk",
				Options: collections.CollectionOptions{Engine: "document", DocumentFormat: format, DocumentConstraints: dcNoPK},
			}); err != nil {
				t.Fatalf("CreateCollection nopk: %v", err)
			}
			colNoPK, err := mgr.OpenCollection("nopk")
			if err != nil {
				t.Fatalf("OpenCollection nopk: %v", err)
			}
			autoStmt := &InsertStmt{
				Table:         "nopk",
				Columns:       []string{"a"},
				ColumnsQuoted: []bool{true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Int64Value(10)}}},
			}
			autoIDs, autoDocs, err := prepareInsertDocsWithConstraints(ctx, mgr, colNoPK, dcNoPK, autoStmt, nil, format, -1)
			if err != nil {
				t.Fatalf("nopk auto insert: %v", err)
			}
			if len(autoIDs[0]) == 0 {
				t.Fatal("expected non-empty auto row ID")
			}
			if format == collections.DocumentFormatBSON {
				if gotID := decodeBSONDocMap(t, autoDocs[0])["_id"]; gotID != string(autoIDs[0]) {
					t.Fatalf("nopk BSON _id mismatch: got %v want %q", gotID, string(autoIDs[0]))
				}
			} else if strings.Contains(string(autoDocs[0]), `"_id"`) {
				t.Fatalf("nopk JSON/template-v1 must omit _id: %s", autoDocs[0])
			}
		})
	}
}

func TestDocConstraintsDirectEncodeDomainAndFallback(t *testing.T) {
	ctx := context.Background()
	for _, format := range docEncodeAllFormats() {
		t.Run(string(format), func(t *testing.T) {
			mgr, cleanup := openDocEncodeTestManager(t)
			defer cleanup()
			db := OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.ExecContext(ctx, `CREATE DOMAIN pos_int AS INTEGER DEFAULT 11 CHECK (VALUE > 0)`); err != nil {
				t.Fatalf("CREATE DOMAIN: %v", err)
			}
			dc := &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "d", Type: collections.RowColInt64, DeclaredType: "pos_int", NotNull: true},
					{Name: "meta", Type: collections.RowColJSON, DeclaredType: "JSONB"},
				},
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "dom_items",
				Options: collections.CollectionOptions{Engine: "document", DocumentFormat: format, DocumentConstraints: dc},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("dom_items")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			if err := persistTableColumnBindingsMap(ctx, mgr, "dom_items", map[string]string{"d": "pos_int"}); err != nil {
				t.Fatalf("persistTableColumnBindingsMap: %v", err)
			}

			// Direct path with domain DEFAULT keyword.
			stmt := &InsertStmt{
				Table:         "dom_items",
				Columns:       []string{"id", "d"},
				ColumnsQuoted: []bool{true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Int64Value(1)}, &IdentExpr{Parts: []string{"DEFAULT"}}}},
			}
			_, docs, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, stmt, nil, format, -1)
			if err != nil {
				t.Fatalf("domain default insert: %v", err)
			}
			if format == collections.DocumentFormatBSON {
				assertBSONValuesEqual(t, "d", decodeBSONDocMap(t, docs[0])["d"], int64(11))
			} else if !bytes.Equal(docs[0], []byte(`{"d":11,"id":1}`)) {
				t.Fatalf("got %s, want {\"d\":11,\"id\":1}", docs[0])
			}

			// Extra domain column not in dc.Columns forces fallback path cleanly.
			if err := persistTableColumnBindingsMap(ctx, mgr, "dom_items", map[string]string{"d": "pos_int", "extra_dom": "pos_int"}); err != nil {
				t.Fatalf("persistTableColumnBindingsMap extra: %v", err)
			}
			_, docsExtra, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, stmt, nil, format, -1)
			if err != nil {
				t.Fatalf("extra domain fallback insert: %v", err)
			}
			if format == collections.DocumentFormatBSON {
				assertBSONValuesEqual(t, "extra_dom", decodeBSONDocMap(t, docsExtra[0])["extra_dom"], int64(11))
			} else if !bytes.Equal(docsExtra[0], []byte(`{"d":11,"extra_dom":11,"id":1}`)) {
				t.Fatalf("got %s, want {\"d\":11,\"extra_dom\":11,\"id\":1}", docsExtra[0])
			}

			// Nested path on nullable JSON col exercises nestedProvided/nestedAssigned fallback.
			nestedStmt := &InsertStmt{
				Table:         "dom_items",
				Columns:       []string{"id", "meta.k"},
				ColumnsQuoted: []bool{true, true},
				Rows:          [][]Expr{{&LiteralExpr{Val: query.Int64Value(2)}, &LiteralExpr{Val: query.StringValue("hello")}}},
			}
			_, docsNested, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, nestedStmt, nil, format, -1)
			if err != nil {
				t.Fatalf("nested fallback insert: %v", err)
			}
			if format == collections.DocumentFormatBSON {
				var decoded struct {
					Meta map[string]any `bson:"meta"`
				}
				if err := bson.Unmarshal(docsNested[0], &decoded); err != nil {
					t.Fatalf("bson.Unmarshal nested: %v", err)
				}
				if decoded.Meta["k"] != "hello" {
					t.Fatalf("nested BSON meta mismatch: %#v", decoded.Meta)
				}
			} else if !bytes.Equal(docsNested[0], []byte(`{"d":11,"extra_dom":11,"id":2,"meta":{"k":"hello"}}`)) {
				t.Fatalf("got %s", docsNested[0])
			}
		})
	}
}

func TestDocConstraintsDirectEncodeBSONNULKeyAndTxAtomicity(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openDocEncodeTestManager(t)
	defer cleanup()
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// Direct helper checks for NUL byte rejection in top-level, nested, and array-nested keys.
	if _, err := appendDocCellBSON(nil, "bad\x00col", collections.RowColumnDef{Name: "bad\x00col", Type: collections.RowColInt64}, collections.RowInt64(1)); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL byte error for top-level BSON key, got %v", err)
	}
	if _, err := appendDocBSONAnyElement(nil, "root", map[string]any{"a\x00b": int64(1)}); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL byte error for nested BSON object key, got %v", err)
	}
	if _, err := appendDocBSONAnyElement(nil, "root", []any{map[string]any{"ok": int64(1)}, map[string]any{"bad\x00k": int64(2)}}); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL byte error for object key inside array, got %v", err)
	}

	// Explicit transaction rejects bad BSON JSON keys (including inside arrays)
	// before staging any row, while keeping NUL inside string values valid.
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
			{Name: "label", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
			{Name: "meta", Type: collections.RowColJSON, DeclaredType: "JSONB", NotNull: true},
		},
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bson_nul_tx",
		Options: collections.CollectionOptions{
			Engine:              "document",
			DocumentFormat:      collections.DocumentFormatBSON,
			DocumentConstraints: dc,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `INSERT INTO bson_nul_tx (id, label, meta) VALUES (1, 'a', '{"bad\u0000key":1}')`); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL byte error for nested object key in tx, got %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO bson_nul_tx (id, label, meta) VALUES (2, 'b', '{"items":[{"ok":1},{"arr\u0000key":2}]}')`); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL byte error for object key inside array in tx, got %v", err)
	}

	// Ensure neither rejected INSERT staged any row inside the transaction.
	var staged int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM bson_nul_tx`).Scan(&staged); err != nil {
		t.Fatalf("COUNT(*) in tx after rejected inserts: %v", err)
	}
	if staged != 0 {
		t.Fatalf("expected 0 staged rows in tx after rejected inserts, got %d", staged)
	}

	// NUL bytes inside string values (both TEXT column and JSON string value) must still succeed.
	if _, err := tx.ExecContext(ctx, `INSERT INTO bson_nul_tx (id, label, meta) VALUES (3, $1, '{"msg":"hi\u0000there"}')`, "val\x00with\x00nul"); err != nil {
		t.Fatalf("valid NUL in string values failed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	col, err := mgr.OpenCollection("bson_nul_tx")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pk3, err := collections.EncodeRowPrimaryKeyID(dc.Columns[0].ToRowColumnDef(), collections.RowInt64(3))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(3): %v", err)
	}
	raw, err := col.Get(pk3)
	if err != nil {
		t.Fatalf("col.Get(3): %v", err)
	}
	var decoded struct {
		Label string            `bson:"label"`
		Meta  map[string]string `bson:"meta"`
	}
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal: %v", err)
	}
	if decoded.Label != "val\x00with\x00nul" || decoded.Meta["msg"] != "hi\x00there" {
		t.Fatalf("NUL string value round-trip mismatch: %+v", decoded)
	}
	var total int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM bson_nul_tx`).Scan(&total); err != nil {
		t.Fatalf("final COUNT(*): %v", err)
	}
	if total != 1 {
		t.Fatalf("expected 1 committed row, got %d", total)
	}
}

func TestDocConstraintsDirectEncodeBSONJSONErrorDoesNotConsumeSerial(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openDocEncodeTestManager(t)
	defer cleanup()

	// Place JSON column BEFORE the omitted SERIAL column in schema order.
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "meta", Type: collections.RowColJSON, DeclaredType: "JSONB", NotNull: true},
			{Name: "seq_id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, AutoIncrement: true, NotNull: true},
		},
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "bson_serial_order",
		Options: collections.CollectionOptions{
			Engine:              "document",
			DocumentFormat:      collections.DocumentFormatBSON,
			DocumentConstraints: dc,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bson_serial_order")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Rejected out-of-range JSON integer must fail before allocating seq_id.
	badIntStmt := &InsertStmt{
		Table:         "bson_serial_order",
		Columns:       []string{"meta"},
		ColumnsQuoted: []bool{true},
		Rows:          [][]Expr{{&LiteralExpr{Val: query.StringValue("9223372036854775808")}}},
	}
	if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, badIntStmt, nil, collections.DocumentFormatBSON, -1); err == nil || !strings.Contains(err.Error(), "out of int64 range") {
		t.Fatalf("expected out-of-range BSON JSON int error, got %v", err)
	}

	// Rejected NUL key inside JSON array must also fail before allocating seq_id.
	badKeyStmt := &InsertStmt{
		Table:         "bson_serial_order",
		Columns:       []string{"meta"},
		ColumnsQuoted: []bool{true},
		Rows:          [][]Expr{{&LiteralExpr{Val: query.StringValue(`{"arr":[{"k\u0000bad":1}]}`)}}},
	}
	if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, badKeyStmt, nil, collections.DocumentFormatBSON, -1); err == nil || !strings.Contains(err.Error(), "NUL byte") {
		t.Fatalf("expected NUL byte error, got %v", err)
	}

	// Next valid insert must receive the very first SERIAL value (1).
	okStmt := &InsertStmt{
		Table:         "bson_serial_order",
		Columns:       []string{"meta"},
		ColumnsQuoted: []bool{true},
		Rows:          [][]Expr{{&LiteralExpr{Val: query.StringValue(`{"ok":1}`)}}},
	}
	ids, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, okStmt, nil, collections.DocumentFormatBSON, -1)
	if err != nil {
		t.Fatalf("valid insert after rejected JSON rows: %v", err)
	}
	wantID1, err := collections.EncodeRowPrimaryKeyID(dc.Columns[1].ToRowColumnDef(), collections.RowInt64(1))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(1): %v", err)
	}
	if !bytes.Equal(ids[0], wantID1) {
		t.Fatalf("rejected JSON rows consumed SERIAL value: got id %q, want %q", string(ids[0]), string(wantID1))
	}
}

func BenchmarkPrepareInsertDocsWithConstraints(b *testing.B) {
	ctx := context.Background()
	dc := &collections.DocumentConstraints{
		Columns: []collections.DocumentColumnConstraint{
			{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", PrimaryKey: true, NotNull: true},
			{Name: "uid", Type: collections.RowColUint64, DeclaredType: "BIGINT UNSIGNED", NotNull: true},
			{Name: "score", Type: collections.RowColFloat64, DeclaredType: "DOUBLE PRECISION", NotNull: true},
			{Name: "active", Type: collections.RowColBool, DeclaredType: "BOOLEAN", NotNull: true},
			{Name: "name", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
			{Name: "note", Type: collections.RowColString, DeclaredType: "TEXT"},
			{Name: "payload", Type: collections.RowColBytes, DeclaredType: "BYTEA"},
		},
	}
	const batchRows = 128
	rows := make([][]Expr, batchRows)
	for i := 0; i < batchRows; i++ {
		rows[i] = []Expr{
			&LiteralExpr{Val: query.Int64Value(int64(i + 1))},
			&LiteralExpr{Val: query.Uint64Value(uint64(100000 + i))},
			&LiteralExpr{Val: query.Float64Value(float64(i)*1.25 + 0.5)},
			&LiteralExpr{Val: query.BoolValue(i%2 == 0)},
			&LiteralExpr{Val: query.StringValue("user-record-name-sample")},
			&LiteralExpr{Val: query.StringValue("plain note with no special chars")},
			&LiteralExpr{Val: query.BytesValue([]byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08})},
		}
	}
	stmt := &InsertStmt{
		Table:         "bench_docs",
		Columns:       []string{"id", "uid", "score", "active", "name", "note", "payload"},
		ColumnsQuoted: []bool{true, true, true, true, true, true, true},
		Rows:          rows,
	}

	for _, format := range docEncodeAllFormats() {
		b.Run(string(format), func(b *testing.B) {
			mgr, cleanup := openDocEncodeTestManager(b)
			defer cleanup()
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "bench_docs",
				Options: collections.CollectionOptions{Engine: "document", DocumentFormat: format, DocumentConstraints: dc},
			}); err != nil {
				b.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bench_docs")
			if err != nil {
				b.Fatalf("OpenCollection: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, _, err := prepareInsertDocsWithConstraints(ctx, mgr, col, dc, stmt, nil, format, -1); err != nil {
					b.Fatalf("prepareInsertDocsWithConstraints: %v", err)
				}
			}
		})
	}
}
