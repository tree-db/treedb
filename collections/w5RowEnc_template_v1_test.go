package collections

import (
	"bytes"
	"encoding/json"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestEncodeRowSchemaValuesSelfContainedInto_AllTypesAndParity(t *testing.T) {
	schema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "z_str", Type: RowColString, Nullable: true},
			{Name: "a_i64", Type: RowColInt64, Nullable: true},
			{Name: "m_u64", Type: RowColUint64, Nullable: true},
			{Name: "b_f64", Type: RowColFloat64, Nullable: true},
			{Name: "c_bool", Type: RowColBool, Nullable: true},
			{Name: "d_bytes", Type: RowColBytes, Nullable: true},
			{Name: "e_json", Type: RowColJSON, Nullable: true},
			{Name: "f_vec", Type: RowColFloat32Vector, Nullable: true},
		},
	}

	rows := [][]RowValue{
		{
			RowString(`hello "world" \ <tag>&` + "\b\f\n\r\t\x00\u2028\u2029🚀"),
			RowInt64(math.MinInt64),
			RowUint64(math.MaxUint64),
			RowFloat64(math.Copysign(0, -1)),
			RowBool(true),
			RowBytes([]byte{0x00, 0x01, 0xfe, 0xff}),
			RowJSON([]byte(`{"nested":{"k":"v","n":9223372036854775807},"arr":[{"x":1},true,null]}`)),
			RowFloat32Vector([]float32{1.5, -2.25, 0, 3.5}),
		},
		{
			RowString("row-two"),
			RowInt64(math.MaxInt64),
			RowUint64(0),
			RowFloat64(1.25e-10),
			RowBool(false),
			RowValue{Bytes: nil}, // non-null nil bytes -> empty bytes
			RowValue{Bytes: nil}, // non-null empty JSON -> null
			RowFloat32Vector([]float32{0.5, 1.0}),
		},
		{
			RowString(""),
			RowInt64(0),
			RowUint64(42),
			RowFloat64(1.5e25),
			RowBool(true),
			RowBytes([]byte{}),
			RowJSON(nil), // non-null nil JSON -> null
			RowValue{Float32Vector: nil},
		},
		{
			RowNull(),
			RowNull(),
			RowNull(),
			RowNull(),
			RowNull(),
			RowNull(),
			RowNull(),
			RowNull(),
		},
		{
			RowString("row-five-nested-same-root-shape"),
			RowInt64(-42),
			RowUint64(1<<63 + 99),
			RowFloat64(3.141592653589793),
			RowBool(false),
			RowBytes([]byte("abc")),
			RowJSON([]byte(`  [1, "two", {"a": 1, "b": {"c": "deep"}}]  `)),
			RowFloat32Vector([]float32{-1.0, 2.0, -3.0}),
		},
	}

	// Pre-populate enc with emitted + learned state to verify
	// EncodeRowSchemaValuesSelfContainedInto NEVER omits TD1I on row 1+.
	var enc TemplateV1Encoder
	if _, err := enc.EncodeDocument([]string{"a_i64", "b_f64"}, []any{int64(1), float64(2)}); err != nil {
		t.Fatalf("seed EncodeDocument: %v", err)
	}
	enc.ids = map[[32]byte]uint64{}

	var slab []byte
	docs := make([][]byte, len(rows))
	for i, row := range rows {
		start := len(slab)
		var err error
		slab, err = enc.EncodeRowSchemaValuesSelfContainedInto(slab, schema, row)
		if err != nil {
			t.Fatalf("row %d EncodeRowSchemaValuesSelfContainedInto: %v", i, err)
		}
		docs[i] = slab[start:len(slab):len(slab)]
		if !bytes.HasPrefix(docs[i], []byte(templateV1InputMagic)) {
			t.Fatalf("row %d doc does not start with TD1I magic: %q", i, docs[i][:min(8, len(docs[i]))])
		}
	}

	// Insert EVERY row independently into its own fresh collection to prove
	// every single row document is 100% self-contained, and verify JSON
	// materialization, GetRow parity, and DB reopen parity.
	for i, doc := range docs {
		dir := filepath.Join(t.TempDir(), "db")
		_, mgr, closeDB := openRowSchemaTestDBAt(t, dir, 256)
		opts, err := NewRowCollectionOptionsWithSchema(DocumentFormatTemplateV1, schema)
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d NewRowCollectionOptionsWithSchema: %v", i, err)
		}
		meta := &CollectionMeta{
			Name:    "items",
			Options: opts,
		}
		col := mustCreateAndOpenRowCol(t, mgr, meta)
		id := []byte("row-id")
		if _, err := col.Insert(id, doc); err != nil {
			_ = closeDB()
			t.Fatalf("row %d independent Insert failed: %v", i, err)
		}

		// Materialize stored TD1D to JSON.
		rawStored, err := col.Get(id)
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d Get: %v", i, err)
		}
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d NewStoredDocumentJSONMaterializer: %v", i, err)
		}
		gotJSON, err := mat.StoredDocumentJSON(rawStored)
		_ = mat.Close()
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d StoredDocumentJSON: %v", i, err)
		}

		// Build reference via EncodeDocument (converting Float32Vector to []any
		// because EncodeDocument does not handle []float32 directly).
		refFields := make([]string, len(schema.Columns))
		refVals := make([]any, len(schema.Columns))
		for ci, colDef := range schema.Columns {
			refFields[ci] = colDef.Name
			rv := rows[i][ci]
			if rv.IsNull {
				refVals[ci] = nil
				continue
			}
			switch colDef.Type {
			case RowColInt64:
				refVals[ci] = rv.Int64
			case RowColUint64:
				refVals[ci] = rv.Uint64
			case RowColFloat64:
				refVals[ci] = rv.Float64
			case RowColBool:
				refVals[ci] = rv.Bool
			case RowColString:
				refVals[ci] = rv.String
			case RowColBytes:
				if rv.Bytes == nil {
					refVals[ci] = []byte{}
				} else {
					refVals[ci] = rv.Bytes
				}
			case RowColJSON:
				if len(rv.Bytes) == 0 {
					refVals[ci] = nil
				} else {
					var parsed any
					dec := json.NewDecoder(bytes.NewReader(rv.Bytes))
					dec.UseNumber()
					if err := dec.Decode(&parsed); err != nil {
						_ = closeDB()
						t.Fatalf("row %d ref json decode: %v", i, err)
					}
					refVals[ci] = parsed
				}
			case RowColFloat32Vector:
				if rv.Float32Vector == nil {
					refVals[ci] = nil
				} else {
					arr := make([]any, len(rv.Float32Vector))
					for vi, fv := range rv.Float32Vector {
						arr[vi] = float64(fv)
					}
					refVals[ci] = arr
				}
			}
		}
		var refEnc TemplateV1Encoder
		refDoc, err := refEnc.EncodeDocument(refFields, refVals)
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d ref EncodeDocument: %v", i, err)
		}
		refCol := mustCreateAndOpenRowCol(t, mgr, &CollectionMeta{
			Name:    "ref_items",
			Options: opts,
		})
		if _, err := refCol.Insert(id, refDoc); err != nil {
			_ = closeDB()
			t.Fatalf("row %d ref Insert: %v", i, err)
		}
		refStored, err := refCol.Get(id)
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d ref Get: %v", i, err)
		}
		refMat, err := refCol.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d ref materializer: %v", i, err)
		}
		refJSON, err := refMat.StoredDocumentJSON(refStored)
		_ = refMat.Close()
		if err != nil {
			_ = closeDB()
			t.Fatalf("row %d ref StoredDocumentJSON: %v", i, err)
		}
		if !bytes.Equal(gotJSON, refJSON) {
			_ = closeDB()
			t.Fatalf("row %d JSON mismatch:\n got=%s\nwant=%s", i, gotJSON, refJSON)
		}

		// Close and reopen DB to verify full reopen parity.
		if err := closeDB(); err != nil {
			t.Fatalf("row %d closeDB: %v", i, err)
		}
		_, mgr2, closeDB2 := openRowSchemaTestDBAt(t, dir, 256)
		col2, err := mgr2.OpenCollection("items")
		if err != nil {
			_ = closeDB2()
			t.Fatalf("row %d reopen OpenCollection: %v", i, err)
		}
		reopenStored, err := col2.Get(id)
		if err != nil {
			_ = closeDB2()
			t.Fatalf("row %d reopen Get: %v", i, err)
		}
		reopenMat, err := col2.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = closeDB2()
			t.Fatalf("row %d reopen materializer: %v", i, err)
		}
		reopenJSON, err := reopenMat.StoredDocumentJSON(reopenStored)
		_ = reopenMat.Close()
		if err != nil {
			_ = closeDB2()
			t.Fatalf("row %d reopen StoredDocumentJSON: %v", i, err)
		}
		if !bytes.Equal(reopenJSON, refJSON) {
			_ = closeDB2()
			t.Fatalf("row %d reopen JSON mismatch:\n got=%s\nwant=%s", i, reopenJSON, refJSON)
		}
		gotRow, found, err := col2.GetRow(id, nil)
		if err != nil || !found {
			_ = closeDB2()
			t.Fatalf("row %d reopen GetRow: found=%v err=%v", i, found, err)
		}
		assertRowValuesMatch(t, i, schema, gotRow, rows[i])
		if err := closeDB2(); err != nil {
			t.Fatalf("row %d closeDB2: %v", i, err)
		}
	}
}

func assertRowValuesMatch(t *testing.T, rowIdx int, schema *RowSchema, got, want []RowValue) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("row %d len=%d want %d", rowIdx, len(got), len(want))
	}
	for ci, col := range schema.Columns {
		g, w := got[ci], want[ci]
		// Non-null empty JSON and nil Float32Vector encode as null.
		wantNull := w.IsNull ||
			(col.Type == RowColJSON && len(w.Bytes) == 0) ||
			(col.Type == RowColFloat32Vector && w.Float32Vector == nil)
		if wantNull {
			if !g.IsNull {
				t.Fatalf("row %d col %q: got non-null %+v want null", rowIdx, col.Name, g)
			}
			continue
		}
		if g.IsNull {
			t.Fatalf("row %d col %q: got null want %+v", rowIdx, col.Name, w)
		}
		switch col.Type {
		case RowColInt64:
			if g.Int64 != w.Int64 {
				t.Fatalf("row %d col %q: got %d want %d", rowIdx, col.Name, g.Int64, w.Int64)
			}
		case RowColUint64:
			if g.Uint64 != w.Uint64 {
				t.Fatalf("row %d col %q: got %d want %d", rowIdx, col.Name, g.Uint64, w.Uint64)
			}
		case RowColFloat64:
			if g.Float64 != w.Float64 {
				t.Fatalf("row %d col %q: got %v want %v", rowIdx, col.Name, g.Float64, w.Float64)
			}
		case RowColBool:
			if g.Bool != w.Bool {
				t.Fatalf("row %d col %q: got %v want %v", rowIdx, col.Name, g.Bool, w.Bool)
			}
		case RowColString:
			if g.String != w.String {
				t.Fatalf("row %d col %q: got %q want %q", rowIdx, col.Name, g.String, w.String)
			}
		case RowColBytes:
			if !bytes.Equal(g.Bytes, w.Bytes) {
				t.Fatalf("row %d col %q: got %x want %x", rowIdx, col.Name, g.Bytes, w.Bytes)
			}
		case RowColFloat32Vector:
			if !reflect.DeepEqual(g.Float32Vector, w.Float32Vector) {
				t.Fatalf("row %d col %q: got %v want %v", rowIdx, col.Name, g.Float32Vector, w.Float32Vector)
			}
		case RowColJSON:
			var gv, wv any
			decG := json.NewDecoder(bytes.NewReader(g.Bytes))
			decG.UseNumber()
			decW := json.NewDecoder(bytes.NewReader(w.Bytes))
			decW.UseNumber()
			if err := decG.Decode(&gv); err != nil {
				t.Fatalf("row %d col %q decode got JSON: %v", rowIdx, col.Name, err)
			}
			if err := decW.Decode(&wv); err != nil {
				t.Fatalf("row %d col %q decode want JSON: %v", rowIdx, col.Name, err)
			}
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("row %d col %q JSON mismatch: got %#v want %#v", rowIdx, col.Name, gv, wv)
			}
		}
	}
}

func TestEncodeRowSchemaValuesSelfContainedInto_ErrorsAndEdgeCases(t *testing.T) {
	var enc TemplateV1Encoder

	// Nil schema.
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, nil, nil); err == nil {
		t.Fatal("expected error for nil schema")
	}

	// Empty schema -> valid empty object TD1I+TD1H.
	emptySchema := &RowSchema{}
	emptyDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, emptySchema, nil)
	if err != nil {
		t.Fatalf("empty schema failed: %v", err)
	}
	if !bytes.HasPrefix(emptyDoc, []byte(templateV1InputMagic)) {
		t.Fatalf("empty schema doc missing TD1I magic")
	}

	// Cell count mismatch.
	s1 := &RowSchema{Columns: []RowColumnDef{{Name: "id", Type: RowColInt64}}}
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, s1, nil); err == nil {
		t.Fatal("expected error for cell count mismatch")
	}

	// Duplicate column name.
	dupSchema := &RowSchema{Columns: []RowColumnDef{
		{Name: "a", Type: RowColInt64},
		{Name: "a", Type: RowColInt64},
	}}
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, dupSchema, []RowValue{RowInt64(1), RowInt64(2)}); err == nil {
		t.Fatal("expected error for duplicate column name")
	}

	// Invalid field names (empty / NUL).
	for _, badName := range []string{"", "a\x00b"} {
		badSchema := &RowSchema{Columns: []RowColumnDef{{Name: badName, Type: RowColInt64}}}
		if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, badSchema, []RowValue{RowInt64(1)}); err == nil {
			t.Fatalf("expected error for invalid field name %q", badName)
		}
	}

	// Float64 NaN / +Inf / -Inf.
	fSchema := &RowSchema{Columns: []RowColumnDef{{Name: "f", Type: RowColFloat64}}}
	for _, badF := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, fSchema, []RowValue{RowFloat64(badF)}); err == nil {
			t.Fatalf("expected error for float64 %v", badF)
		}
	}

	// Float32Vector NaN / +Inf / -Inf.
	vSchema := &RowSchema{Columns: []RowColumnDef{{Name: "v", Type: RowColFloat32Vector}}}
	for _, badV := range [][]float32{
		{1.0, float32(math.NaN())},
		{float32(math.Inf(1))},
		{float32(math.Inf(-1))},
	} {
		if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, vSchema, []RowValue{RowFloat32Vector(badV)}); err == nil {
			t.Fatalf("expected error for float32_vector %v", badV)
		}
	}

	// Float32Vector array length boundary: templateV1MaxArrayElements accepted,
	// templateV1MaxArrayElements+1 rejected fail-closed before encoding.
	maxVec := make([]float32, templateV1MaxArrayElements)
	maxVecDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, vSchema, []RowValue{RowFloat32Vector(maxVec)})
	if err != nil {
		t.Fatalf("expected float32_vector of len=%d to succeed: %v", templateV1MaxArrayElements, err)
	}
	if !bytes.HasPrefix(maxVecDoc, []byte(templateV1InputMagic)) {
		t.Fatalf("max-length float32_vector doc missing TD1I magic")
	}
	overMaxVec := make([]float32, templateV1MaxArrayElements+1)
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, vSchema, []RowValue{RowFloat32Vector(overMaxVec)}); err == nil {
		t.Fatalf("expected error for float32_vector of len=%d (> max %d)", len(overMaxVec), templateV1MaxArrayElements)
	}

	// RowColJSON non-nil empty slice / malformed / trailing garbage / whitespace-only.
	jSchema := &RowSchema{Columns: []RowColumnDef{{Name: "j", Type: RowColJSON}}}
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, jSchema, []RowValue{RowJSON([]byte{})}); err == nil {
		t.Fatal("expected error for non-nil empty RowJSON([]byte{})")
	}
	for _, badJSON := range []string{
		"   ",
		"{bad}",
		`{"a":1} trailing`,
		`123 456`,
		`[1,2`,
		`{"":1}`, // empty field name inside nested object
	} {
		if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, jSchema, []RowValue{RowJSON([]byte(badJSON))}); err == nil {
			t.Fatalf("expected error for invalid JSON %q", badJSON)
		}
	}

	// Unsupported column type (both non-null and NULL cells must fail closed).
	uSchema := &RowSchema{Columns: []RowColumnDef{{Name: "x", Type: RowColumnType("bogus"), Nullable: true}}}
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, uSchema, []RowValue{RowInt64(1)}); err == nil {
		t.Fatal("expected error for unsupported column type (non-null)")
	}
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, uSchema, []RowValue{RowNull()}); err == nil {
		t.Fatal("expected error for unsupported column type (NULL cell)")
	}

	// In-place schema mutation must not hit stale cached plan.
	mutSchema := &RowSchema{Columns: []RowColumnDef{{Name: "a", Type: RowColInt64}}}
	doc1, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, mutSchema, []RowValue{RowInt64(7)})
	if err != nil {
		t.Fatalf("mutSchema doc1: %v", err)
	}
	mutSchema.Columns[0].Name = "b"
	doc2, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, mutSchema, []RowValue{RowInt64(7)})
	if err != nil {
		t.Fatalf("mutSchema doc2: %v", err)
	}
	if bytes.Equal(doc1, doc2) {
		t.Fatal("in-place mutated schema produced identical template bytes (stale cache hit)")
	}

	// String-backed RowColJSON (Bytes == nil OR non-nil empty Bytes == []byte{},
	// with non-empty String) must match rowValueJSONBytes fallback semantics,
	// reject malformed JSON, reject empty Bytes with empty String, and honor IsNull.
	strJSONSchema := &RowSchema{Columns: []RowColumnDef{{Name: "j", Type: RowColJSON, Nullable: true}}}
	validStrDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{{String: `{"k":"v","n":42}`}})
	if err != nil {
		t.Fatalf("string-backed RowColJSON valid failed: %v", err)
	}
	validEmptyBytesWithStrDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{{Bytes: []byte{}, String: `{"k":"v","n":42}`}})
	if err != nil {
		t.Fatalf("empty-Bytes + String RowColJSON fallback failed: %v", err)
	}
	validBytesDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{{Bytes: []byte(`{"k":"v","n":42}`)}})
	if err != nil {
		t.Fatalf("bytes-backed RowColJSON valid failed: %v", err)
	}
	if !bytes.Equal(validStrDoc, validBytesDoc) {
		t.Fatalf("string-backed RowColJSON bytes mismatch:\n got=%x\nwant=%x", validStrDoc, validBytesDoc)
	}
	if !bytes.Equal(validEmptyBytesWithStrDoc, validBytesDoc) {
		t.Fatalf("empty-Bytes + String RowColJSON bytes mismatch:\n got=%x\nwant=%x", validEmptyBytesWithStrDoc, validBytesDoc)
	}
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{{Bytes: []byte{}, String: ""}}); err == nil {
		t.Fatal("expected error for empty Bytes with empty String RowColJSON")
	}
	for _, badStr := range []string{"{bad}", "   ", `{"a":1} trailing`} {
		if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{{String: badStr}}); err == nil {
			t.Fatalf("expected error for malformed string-backed RowColJSON %q", badStr)
		}
	}
	// IsNull must take precedence even when String is populated (and malformed).
	nullStrDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{{IsNull: true, String: "{not-json"}})
	if err != nil {
		t.Fatalf("IsNull string-backed RowColJSON failed: %v", err)
	}
	nullPlainDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, strJSONSchema, []RowValue{RowNull()})
	if err != nil {
		t.Fatalf("RowNull failed: %v", err)
	}
	if !bytes.Equal(nullStrDoc, nullPlainDoc) {
		t.Fatalf("IsNull string-backed RowColJSON did not encode as null")
	}
}

func buildZeroJSONArrayBytes(n int) []byte {
	if n <= 0 {
		return []byte("[]")
	}
	buf := make([]byte, 0, 2*n+1)
	buf = append(buf, '[', '0')
	for i := 1; i < n; i++ {
		buf = append(buf, ',', '0')
	}
	return append(buf, ']')
}

func TestEncodeRowSchemaValuesSelfContainedInto_JSONArrayMaxElements(t *testing.T) {
	var enc TemplateV1Encoder
	jSchema := &RowSchema{Columns: []RowColumnDef{{Name: "j", Type: RowColJSON}}}

	maxLen := int(templateV1MaxArrayElements)
	// Exact limit (templateV1MaxArrayElements) must be accepted.
	maxArrJSON := buildZeroJSONArrayBytes(maxLen)
	maxDoc, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, jSchema, []RowValue{RowJSON(maxArrJSON)})
	if err != nil {
		t.Fatalf("expected JSON array of len=%d to succeed: %v", maxLen, err)
	}
	if !bytes.HasPrefix(maxDoc, []byte(templateV1InputMagic)) {
		t.Fatalf("max-length JSON array doc missing TD1I magic")
	}

	// One element over limit (top-level JSON array) must be rejected fail-closed.
	overArrJSON := buildZeroJSONArrayBytes(maxLen + 1)
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, jSchema, []RowValue{RowJSON(overArrJSON)}); err == nil {
		t.Fatalf("expected error for top-level JSON array of len=%d (> max %d)", maxLen+1, maxLen)
	} else if !strings.Contains(err.Error(), "array length exceeds maximum") {
		t.Fatalf("unexpected error for oversized top-level JSON array: %v", err)
	}

	// One element over limit nested inside a JSON object must also be rejected.
	nestedOverJSON := make([]byte, 0, len(overArrJSON)+12)
	nestedOverJSON = append(nestedOverJSON, `{"nested":`...)
	nestedOverJSON = append(nestedOverJSON, overArrJSON...)
	nestedOverJSON = append(nestedOverJSON, '}')
	if _, err := enc.EncodeRowSchemaValuesSelfContainedInto(nil, jSchema, []RowValue{RowJSON(nestedOverJSON)}); err == nil {
		t.Fatalf("expected error for nested JSON array of len=%d (> max %d)", maxLen+1, maxLen)
	} else if !strings.Contains(err.Error(), "array length exceeds maximum") {
		t.Fatalf("unexpected error for oversized nested JSON array: %v", err)
	}

	// Verify appendValue also enforces the limit directly for []string.
	var state templateV1BuildState
	overStrs := make([]string, maxLen+1)
	if _, err := state.appendValue(nil, overStrs); err == nil {
		t.Fatalf("expected error for []string of len=%d (> max %d)", len(overStrs), maxLen)
	} else if !strings.Contains(err.Error(), "array length exceeds maximum") {
		t.Fatalf("unexpected error for oversized []string: %v", err)
	}
}
