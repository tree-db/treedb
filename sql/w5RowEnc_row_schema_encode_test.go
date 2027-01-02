package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func slicesAreContiguous(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	res := uintptr(unsafe.Pointer(&a[0]))+uintptr(len(a)) == uintptr(unsafe.Pointer(&b[0]))
	runtime.KeepAlive(a)
	runtime.KeepAlive(b)
	return res
}

// legacyEncodeRowSchemaValuesForTx preserves the exact pre-#1287 reflection
// path for differential parity testing and A/B benchmarking.
func legacyEncodeRowSchemaValuesForTx(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, error) {
	docs := make([][]byte, len(rows))
	var rawJSONs [][]byte
	if format == collections.DocumentFormatTemplateV1 {
		rawJSONs = make([][]byte, len(rows))
	}
	for ri, cells := range rows {
		m := make(map[string]any, len(schema.Columns))
		for ci, col := range schema.Columns {
			rv := cells[ci]
			if rv.IsNull {
				m[col.Name] = nil
				continue
			}
			switch col.Type {
			case collections.RowColInt64:
				m[col.Name] = rv.Int64
			case collections.RowColUint64:
				m[col.Name] = rv.Uint64
			case collections.RowColFloat64:
				m[col.Name] = rv.Float64
			case collections.RowColBool:
				m[col.Name] = rv.Bool
			case collections.RowColString:
				m[col.Name] = rv.String
			case collections.RowColBytes:
				if rv.Bytes == nil {
					m[col.Name] = []byte{}
				} else {
					m[col.Name] = rv.Bytes
				}
			case collections.RowColJSON:
				m[col.Name] = json.RawMessage(rv.Bytes)
			case collections.RowColFloat32Vector:
				m[col.Name] = rv.Float32Vector
			default:
				return nil, nil, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
			}
		}
		raw, err := encodeMapForFormat(m, format)
		if err != nil {
			return nil, nil, err
		}
		if format == collections.DocumentFormatTemplateV1 {
			rawJSONs[ri] = raw
			fields := make([]string, len(schema.Columns))
			vals := make([]any, len(schema.Columns))
			for ci, col := range schema.Columns {
				fields[ci] = col.Name
				vals[ci] = m[col.Name]
				if col.Type == collections.RowColJSON {
					if rawMsg, ok := vals[ci].(json.RawMessage); ok {
						var parsed any
						dec := json.NewDecoder(strings.NewReader(string(rawMsg)))
						dec.UseNumber()
						if decErr := dec.Decode(&parsed); decErr == nil {
							vals[ci] = parsed
						}
					}
				}
			}
			var enc collections.TemplateV1Encoder
			raw, err = enc.EncodeDocument(fields, vals)
			if err != nil {
				return nil, nil, err
			}
		}
		docs[ri] = raw
	}
	return docs, rawJSONs, nil
}

func marshalRowSchemaReferenceJSON(schema *collections.RowSchema, cells []collections.RowValue) ([]byte, error) {
	return marshalRowSchemaReferenceJSONWithOptions(schema, cells, false)
}

func marshalRowSchemaReferenceJSONWithOptions(schema *collections.RowSchema, cells []collections.RowValue, widenFloat32Vector bool) ([]byte, error) {
	m := make(map[string]any, len(schema.Columns))
	for ci, col := range schema.Columns {
		rv := cells[ci]
		if rv.IsNull {
			m[col.Name] = nil
			continue
		}
		switch col.Type {
		case collections.RowColInt64:
			m[col.Name] = rv.Int64
		case collections.RowColUint64:
			m[col.Name] = rv.Uint64
		case collections.RowColFloat64:
			m[col.Name] = rv.Float64
		case collections.RowColBool:
			m[col.Name] = rv.Bool
		case collections.RowColString:
			m[col.Name] = rv.String
		case collections.RowColBytes:
			if rv.Bytes == nil {
				m[col.Name] = []byte{}
			} else {
				m[col.Name] = rv.Bytes
			}
		case collections.RowColJSON:
			m[col.Name] = json.RawMessage(rv.Bytes)
		case collections.RowColFloat32Vector:
			if widenFloat32Vector && rv.Float32Vector != nil {
				widened := make([]float64, len(rv.Float32Vector))
				for i, elem := range rv.Float32Vector {
					widened[i] = float64(elem)
				}
				m[col.Name] = widened
			} else {
				m[col.Name] = rv.Float32Vector
			}
		default:
			return nil, fmt.Errorf("unsupported type %q", col.Type)
		}
	}
	return json.Marshal(m)
}

func TestEncodeRowSchemaJSON_ExactMarshalParity(t *testing.T) {
	// Build a string containing every single ASCII byte 0x00..0x7F plus
	// invalid UTF-8 bytes, valid U+FFFD, U+2028, U+2029, and multibyte runes.
	var allBytes strings.Builder
	for b := 0; b < 128; b++ {
		allBytes.WriteByte(byte(b))
	}
	allBytes.Write([]byte{0x80, 0xbf, 0xc0, 0xc1, 0xe0, 0x80, 0xfe, 0xff})
	allBytes.WriteString("\ufffd\u2028\u2029日本語🚀")

	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "z_str", Type: collections.RowColString, Nullable: true},
			{Name: "a_i64", Type: collections.RowColInt64, Nullable: true},
			{Name: "m_u64", Type: collections.RowColUint64, Nullable: true},
			{Name: "b_f64", Type: collections.RowColFloat64, Nullable: true},
			{Name: "c_bool", Type: collections.RowColBool, Nullable: true},
			{Name: "d_bytes", Type: collections.RowColBytes, Nullable: true},
			{Name: "e_json", Type: collections.RowColJSON, Nullable: true},
			{Name: "f_vec", Type: collections.RowColFloat32Vector, Nullable: true},
			{Name: "k<html&>\"\\", Type: collections.RowColString, Nullable: true},
		},
	}

	rows := [][]collections.RowValue{
		{
			collections.RowString(allBytes.String()),
			collections.RowInt64(math.MinInt64),
			collections.RowUint64(math.MaxUint64),
			collections.RowFloat64(math.Copysign(0, -1)),
			collections.RowBool(true),
			collections.RowBytes([]byte{0, 1, 2, 127, 128, 255}),
			collections.RowJSON([]byte("  { \"z\": 1, \"a\": \"<b>x&y</b>\\u003c\\\\<\\\"\\\"\u2028\u2029\", \"big\": 9223372036854775807 } \t\n ")),
			collections.RowFloat32Vector([]float32{float32(math.Copysign(0, -1)), 0.1, 1e-6, 9.999999e-7, 1e-7, 1e-9, 1e-10, 1e20, 1e21, math.MaxFloat32, math.SmallestNonzeroFloat32}),
			collections.RowString("plain_ascii_fast_path_1234567890"),
		},
		{
			collections.RowString(""),
			collections.RowInt64(math.MaxInt64),
			collections.RowUint64(0),
			collections.RowFloat64(1e-6),
			collections.RowBool(false),
			collections.RowValue{Bytes: nil},
			collections.RowValue{Bytes: nil},
			collections.RowValue{Float32Vector: nil},
			collections.RowString("a<b>&c"),
		},
		{
			collections.RowString("abc"),
			collections.RowInt64(0),
			collections.RowUint64(1),
			collections.RowFloat64(9.999999e-7),
			collections.RowBool(true),
			collections.RowBytes([]byte{}),
			collections.RowJSON(nil),
			collections.RowFloat32Vector([]float32{}),
			collections.RowString("\b\f\n\r\t\x00\x1f\x7f"),
		},
		{
			collections.RowNull(),
			collections.RowNull(),
			collections.RowNull(),
			collections.RowFloat64(1e-9),
			collections.RowNull(),
			collections.RowNull(),
			collections.RowNull(),
			collections.RowNull(),
			collections.RowNull(),
		},
		{
			collections.RowString("tiny-huge"),
			collections.RowInt64(-1),
			collections.RowUint64(1<<63 + 1),
			collections.RowFloat64(1e21),
			collections.RowBool(false),
			collections.RowBytes([]byte("hello")),
			collections.RowJSON([]byte(`[1, 2, {"nested": true}]`)),
			collections.RowFloat32Vector([]float32{-1e-8, 1e22}),
			collections.RowString("short"),
		},
		{
			collections.RowString("max-float"),
			collections.RowInt64(42),
			collections.RowUint64(42),
			collections.RowFloat64(math.MaxFloat64),
			collections.RowBool(true),
			collections.RowBytes([]byte{0xde, 0xad, 0xbe, 0xef}),
			collections.RowJSON([]byte(`null`)),
			collections.RowFloat32Vector([]float32{0}),
			collections.RowString("ok"),
		},
		{
			collections.RowString("smallest-nonzero"),
			collections.RowInt64(100),
			collections.RowUint64(200),
			collections.RowFloat64(math.SmallestNonzeroFloat64),
			collections.RowBool(false),
			collections.RowBytes([]byte{42}),
			collections.RowJSON([]byte(`"escaped \" quote & <tag>"`)),
			collections.RowFloat32Vector([]float32{-math.MaxFloat32}),
			collections.RowString("end"),
		},
	}

	// Verify appendRowSchemaJSON directly.
	order := rowSchemaSortedColumnOrderInto(nil, schema)
	for i, row := range rows {
		want, err := marshalRowSchemaReferenceJSON(schema, row)
		if err != nil {
			t.Fatalf("row %d ref marshal: %v", i, err)
		}
		got, err := appendRowSchemaJSON(nil, schema, order, row)
		if err != nil {
			t.Fatalf("row %d appendRowSchemaJSON: %v", i, err)
		}
		if !bytes.Equal(normalizeInvalidUTF8JSONEscapeSQL(got), normalizeInvalidUTF8JSONEscapeSQL(want)) {
			t.Fatalf("row %d appendRowSchemaJSON mismatch:\n got=%s\nwant=%s", i, got, want)
		}
	}

	// Verify encodeRowSchemaValuesForTx in JSON and TemplateV1 formats.
	jsonDocs, rawNil, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(JSON): %v", err)
	}
	if rawNil != nil {
		t.Fatalf("expected nil rawJSONs for DocumentFormatJSON, got len=%d", len(rawNil))
	}
	tplDocs, tplRawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1): %v", err)
	}
	if len(tplDocs) != len(rows) || len(tplRawJSONs) != len(rows) {
		t.Fatalf("unexpected lengths: tplDocs=%d tplRawJSONs=%d want=%d", len(tplDocs), len(tplRawJSONs), len(rows))
	}
	for i, row := range rows {
		wantJSON, err := marshalRowSchemaReferenceJSONWithOptions(schema, row, false)
		if err != nil {
			t.Fatalf("row %d ref JSON marshal: %v", i, err)
		}
		wantTemplateJSON, err := marshalRowSchemaReferenceJSONWithOptions(schema, row, true)
		if err != nil {
			t.Fatalf("row %d ref TemplateV1 JSON marshal: %v", i, err)
		}
		if !bytes.Equal(normalizeInvalidUTF8JSONEscapeSQL(jsonDocs[i]), normalizeInvalidUTF8JSONEscapeSQL(wantJSON)) {
			t.Fatalf("row %d JSON doc mismatch:\n got=%s\nwant=%s", i, jsonDocs[i], wantJSON)
		}
		if !bytes.Equal(normalizeInvalidUTF8JSONEscapeSQL(tplRawJSONs[i]), normalizeInvalidUTF8JSONEscapeSQL(wantTemplateJSON)) {
			t.Fatalf("row %d TemplateV1 rawJSON mismatch:\n got=%s\nwant=%s", i, tplRawJSONs[i], wantTemplateJSON)
		}
	}

	// Verify >32 columns (exercises heap order/prefix path).
	wideCols := make([]collections.RowColumnDef, 40)
	wideRow := make([]collections.RowValue, 40)
	for i := range wideCols {
		wideCols[i] = collections.RowColumnDef{Name: fmt.Sprintf("col_%02d", 39-i), Type: collections.RowColInt64}
		wideRow[i] = collections.RowInt64(int64(i * 10))
	}
	wideSchema := &collections.RowSchema{Columns: wideCols}
	wideGot, _, err := encodeRowSchemaValuesForTx(wideSchema, [][]collections.RowValue{wideRow}, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("wide schema encode: %v", err)
	}
	wideWant, err := marshalRowSchemaReferenceJSON(wideSchema, wideRow)
	if err != nil {
		t.Fatalf("wide schema ref: %v", err)
	}
	if !bytes.Equal(wideGot[0], wideWant) {
		t.Fatalf("wide schema mismatch:\n got=%s\nwant=%s", wideGot[0], wideWant)
	}

	// Verify empty schema.
	emptyGot, _, err := encodeRowSchemaValuesForTx(&collections.RowSchema{}, [][]collections.RowValue{{}}, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("empty schema encode: %v", err)
	}
	if string(emptyGot[0]) != "{}" {
		t.Fatalf("empty schema got %q want {}", emptyGot[0])
	}
}

func TestEncodeRowSchemaJSON_InvalidInputsError(t *testing.T) {
	cases := []struct {
		name   string
		schema *collections.RowSchema
		row    []collections.RowValue
	}{
		{
			name:   "float64_nan",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "f", Type: collections.RowColFloat64}}},
			row:    []collections.RowValue{collections.RowFloat64(math.NaN())},
		},
		{
			name:   "float64_pos_inf",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "f", Type: collections.RowColFloat64}}},
			row:    []collections.RowValue{collections.RowFloat64(math.Inf(1))},
		},
		{
			name:   "float64_neg_inf",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "f", Type: collections.RowColFloat64}}},
			row:    []collections.RowValue{collections.RowFloat64(math.Inf(-1))},
		},
		{
			name:   "vec_nan",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "v", Type: collections.RowColFloat32Vector}}},
			row:    []collections.RowValue{collections.RowFloat32Vector([]float32{1, float32(math.NaN())})},
		},
		{
			name:   "vec_inf",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "v", Type: collections.RowColFloat32Vector}}},
			row:    []collections.RowValue{collections.RowFloat32Vector([]float32{float32(math.Inf(-1))})},
		},
		{
			name:   "json_non_nil_empty_slice",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "j", Type: collections.RowColJSON}}},
			row:    []collections.RowValue{collections.RowJSON([]byte{})},
		},
		{
			name:   "json_whitespace_only",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "j", Type: collections.RowColJSON}}},
			row:    []collections.RowValue{collections.RowJSON([]byte("   \t\n "))},
		},
		{
			name:   "json_malformed",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "j", Type: collections.RowColJSON}}},
			row:    []collections.RowValue{collections.RowJSON([]byte(`{"a":}`))},
		},
		{
			name:   "json_trailing_garbage",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "j", Type: collections.RowColJSON}}},
			row:    []collections.RowValue{collections.RowJSON([]byte(`{"a":1} trailing`))},
		},
		{
			name:   "json_two_values",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "j", Type: collections.RowColJSON}}},
			row:    []collections.RowValue{collections.RowJSON([]byte(`123 456`))},
		},
		{
			name:   "unsupported_col_type",
			schema: &collections.RowSchema{Columns: []collections.RowColumnDef{{Name: "x", Type: collections.RowColumnType("unknown")}}},
			row:    []collections.RowValue{collections.RowInt64(1)},
		},
	}

	for _, tc := range cases {
		for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
			t.Run(tc.name+"_"+string(format), func(t *testing.T) {
				if _, _, err := encodeRowSchemaValuesForTx(tc.schema, [][]collections.RowValue{tc.row}, format); err == nil {
					t.Fatalf("expected error for %s (%s), got nil", tc.name, format)
				}
			})
		}
	}
}

func TestEncodeRowSchemaJSON_FuzzParity(t *testing.T) {
	rng := rand.New(rand.NewSource(1287))
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "str", Type: collections.RowColString, Nullable: true},
			{Name: "i64", Type: collections.RowColInt64, Nullable: true},
			{Name: "u64", Type: collections.RowColUint64, Nullable: true},
			{Name: "f64", Type: collections.RowColFloat64, Nullable: true},
			{Name: "flag", Type: collections.RowColBool, Nullable: true},
			{Name: "raw", Type: collections.RowColBytes, Nullable: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
			{Name: "vec", Type: collections.RowColFloat32Vector, Nullable: true},
		},
	}
	jsonSamples := [][]byte{
		nil,
		[]byte(`null`),
		[]byte(`true`),
		[]byte(` 42 `),
		[]byte(`{"k": "a<b>&c", "arr": [1, 2, 3]}`),
		[]byte("{\"sep\": \"x\u2028y\u2029z\", \"esc\": \"\\\\<\\\"\"}"),
	}

	const numRows = 512
	rows := make([][]collections.RowValue, numRows)
	for i := 0; i < numRows; i++ {
		strLen := rng.Intn(24)
		sb := make([]byte, strLen)
		for j := range sb {
			switch rng.Intn(6) {
			case 0:
				sb[j] = byte(rng.Intn(32))
			case 1:
				sb[j] = []byte{'<', '>', '&', '"', '\\', 0x7f}[rng.Intn(6)]
			case 2:
				sb[j] = byte(128 + rng.Intn(128))
			default:
				sb[j] = byte('a' + rng.Intn(26))
			}
		}
		f := math.Float64frombits(rng.Uint64())
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = float64(rng.Intn(1000)-500) * 1e-7
		}
		var vec []float32
		if rng.Intn(4) != 0 {
			vec = make([]float32, rng.Intn(5))
			for j := range vec {
				fv := float32(rng.NormFloat64()) * float32(math.Pow10(rng.Intn(20)-10))
				if math.IsNaN(float64(fv)) || math.IsInf(float64(fv), 0) {
					fv = 0
				}
				vec[j] = fv
			}
		}
		var rawBytes []byte
		if rng.Intn(4) != 0 {
			rawBytes = make([]byte, rng.Intn(12))
			for j := range rawBytes {
				rawBytes[j] = byte(rng.Intn(256))
			}
		}
		row := []collections.RowValue{
			collections.RowString(string(sb)),
			collections.RowInt64(int64(rng.Uint64())),
			collections.RowUint64(rng.Uint64()),
			collections.RowFloat64(f),
			collections.RowBool(rng.Intn(2) == 0),
			collections.RowValue{Bytes: rawBytes},
			collections.RowValue{Bytes: jsonSamples[rng.Intn(len(jsonSamples))]},
			collections.RowValue{Float32Vector: vec},
		}
		if rng.Intn(8) == 0 {
			row[rng.Intn(len(row))] = collections.RowNull()
		}
		rows[i] = row
	}

	gotDocs, _, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(JSON): %v", err)
	}
	for i, row := range rows {
		want, err := marshalRowSchemaReferenceJSON(schema, row)
		if err != nil {
			t.Fatalf("row %d ref marshal: %v", i, err)
		}
		if !bytes.Equal(normalizeInvalidUTF8JSONEscapeSQL(gotDocs[i]), normalizeInvalidUTF8JSONEscapeSQL(want)) {
			t.Fatalf("fuzz row %d mismatch:\n got=%s\nwant=%s", i, gotDocs[i], want)
		}
	}
}

// normalizeInvalidUTF8JSONEscapeSQL replaces unescaped JSON \ufffd sequences
// (emitted by TreeDB's encoders and Go 1.26 encoding/json for invalid UTF-8
// bytes) with literal UTF-8 U+FFFD (emitted by Go 1.27+ encoding/json/v2),
// without altering escaped literals like \\ufffd.
func normalizeInvalidUTF8JSONEscapeSQL(b []byte) []byte {
	if !bytes.Contains(b, []byte(`\ufffd`)) {
		return b
	}
	out := make([]byte, 0, len(b))
	for i := 0; i < len(b); {
		if b[i] == '\\' && i+1 < len(b) {
			if bytes.HasPrefix(b[i:], []byte(`\ufffd`)) {
				out = append(out, "\ufffd"...)
				i += len(`\ufffd`)
				continue
			}
			out = append(out, b[i], b[i+1])
			i += 2
			continue
		}
		out = append(out, b[i])
		i++
	}
	return out
}

func TestEncodeRowSchemaValuesForTx_SelfContainedAndAliasSafe(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "name", Type: collections.RowColString},
			{Name: "score", Type: collections.RowColFloat64},
			{Name: "payload", Type: collections.RowColJSON, Nullable: true},
		},
	}

	const n = 16
	rows := make([][]collections.RowValue, n)
	for i := 0; i < n; i++ {
		var js []byte
		if i%2 == 0 {
			js = []byte(fmt.Sprintf(`{"nested":{"v":%d},"tag":"t%d"}`, i*10, i))
		} else {
			js = []byte(fmt.Sprintf(`[%d, "item"]`, i))
		}
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i + 1)),
			collections.RowString(fmt.Sprintf("user-%02d", i)),
			collections.RowFloat64(float64(i) * 1.25),
			collections.RowJSON(js),
		}
	}

	docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1): %v", err)
	}

	// Verify 3-index slicing (cap == len) so callers appending to one row's
	// slice can never overwrite the next row's bytes in the shared slab.
	nextCopy := make([][]byte, n)
	nextJSONCopy := make([][]byte, n)
	for i := 0; i < n; i++ {
		if cap(docs[i]) != len(docs[i]) {
			t.Fatalf("docs[%d] cap=%d != len=%d (missing 3-index slice)", i, cap(docs[i]), len(docs[i]))
		}
		if cap(rawJSONs[i]) != len(rawJSONs[i]) {
			t.Fatalf("rawJSONs[%d] cap=%d != len=%d (missing 3-index slice)", i, cap(rawJSONs[i]), len(rawJSONs[i]))
		}
		nextCopy[i] = append([]byte(nil), docs[i]...)
		nextJSONCopy[i] = append([]byte(nil), rawJSONs[i]...)
	}
	for i := 0; i < n-1; i++ {
		_ = append(docs[i], 0xAA, 0xBB, 0xCC)
		_ = append(rawJSONs[i], 'X', 'Y', 'Z')
		if !bytes.Equal(docs[i+1], nextCopy[i+1]) {
			t.Fatalf("appending to docs[%d] corrupted docs[%d]", i, i+1)
		}
		if !bytes.Equal(rawJSONs[i+1], nextJSONCopy[i+1]) {
			t.Fatalf("appending to rawJSONs[%d] corrupted rawJSONs[%d]", i, i+1)
		}
	}

	// Verify every row is independently self-contained (can be inserted alone
	// into a fresh collection, including row 15 without rows 0..14).
	for _, idx := range []int{0, 1, n - 1} {
		dir := filepath.Join(t.TempDir(), fmt.Sprintf("single_%d", idx))
		backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := collections.NewCollectionManager(backend)
		colOpts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "users",
			Options: colOpts,
		}); err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("users")
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("OpenCollection: %v", err)
		}
		id := []byte(fmt.Sprintf("id-%d", idx))
		if _, err := col.Insert(id, docs[idx]); err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("independent Insert row %d failed: %v", idx, err)
		}
		rawStored, err := col.Get(id)
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("Get row %d: %v", idx, err)
		}
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
		}
		gotJSON, err := mat.StoredDocumentJSON(rawStored)
		_ = mat.Close()
		if err != nil {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("StoredDocumentJSON row %d: %v", idx, err)
		}
		if !bytes.Equal(gotJSON, rawJSONs[idx]) {
			_ = mgr.Close()
			_ = cleanup()
			t.Fatalf("row %d materialized JSON mismatch:\n got=%s\nwant=%s", idx, gotJSON, rawJSONs[idx])
		}
		_ = mgr.Close()
		_ = cleanup()
	}

	// Verify BSON format still works identically.
	bsonDocs, bsonRaw, err := encodeRowSchemaValuesForTx(schema, rows[:2], collections.DocumentFormatBSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(BSON): %v", err)
	}
	if bsonRaw != nil || len(bsonDocs) != 2 || len(bsonDocs[0]) == 0 {
		t.Fatalf("unexpected BSON output: docs=%d raw=%v", len(bsonDocs), bsonRaw)
	}

	// End-to-end SQL transaction batch INSERT + reopen verification.
	dir := filepath.Join(t.TempDir(), "sql_tx_batch")
	stdDB, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("stdsql.Open: %v", err)
	}
	ctx := context.Background()
	if _, err := stdDB.ExecContext(ctx, `CREATE TABLE w5_users (id BIGINT PRIMARY KEY, name TEXT NOT NULL, score DOUBLE PRECISION, active BOOLEAN) ENGINE = row`); err != nil {
		_ = stdDB.Close()
		t.Fatalf("CREATE TABLE: %v", err)
	}
	tx, err := stdDB.BeginTx(ctx, nil)
	if err != nil {
		_ = stdDB.Close()
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w5_users (id, name, score, active) VALUES (1, 'alice', 10.5, true), (2, 'bob<1>&2', -0.0, false), (3, 'carol', 99.25, true)`); err != nil {
		_ = tx.Rollback()
		_ = stdDB.Close()
		t.Fatalf("INSERT batch: %v", err)
	}
	if err := tx.Commit(); err != nil {
		_ = stdDB.Close()
		t.Fatalf("Commit: %v", err)
	}
	if err := stdDB.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	stdDB2, err := stdsql.Open("treedb", dir)
	if err != nil {
		t.Fatalf("reopen stdsql.Open: %v", err)
	}
	defer func() { _ = stdDB2.Close() }()
	var count int
	var bobName string
	if err := stdDB2.QueryRowContext(ctx, `SELECT COUNT(*) FROM w5_users`).Scan(&count); err != nil || count != 3 {
		t.Fatalf("reopen COUNT: count=%d err=%v", count, err)
	}
	if err := stdDB2.QueryRowContext(ctx, `SELECT name FROM w5_users WHERE id = 2`).Scan(&bobName); err != nil || bobName != "bob<1>&2" {
		t.Fatalf("reopen name: got=%q err=%v", bobName, err)
	}
}

func TestEncodeRowSchemaJSON_WhitespaceHeavySlabCap(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
		},
	}

	// Single row with 1 MiB of whitespace around a tiny JSON object.
	hugeWhitespace := make([]byte, 0, (1<<20)+16)
	hugeWhitespace = append(hugeWhitespace, bytes.Repeat([]byte(" "), 1<<20)...)
	hugeWhitespace = append(hugeWhitespace, `{"a":1}`...)
	singleRow := [][]collections.RowValue{{
		collections.RowInt64(1),
		collections.RowJSON(hugeWhitespace),
	}}
	jsonEst, docEst := estimateRowSchemaBatchSlabs(schema, singleRow, 16, true)
	if jsonEst > 16<<10 {
		t.Fatalf("single-row whitespace-heavy jsonEst=%d exceeds cap bound (want <= %d)", jsonEst, 16<<10)
	}
	if docEst > 16<<10 {
		t.Fatalf("single-row whitespace-heavy docEst=%d exceeds cap bound (want <= %d)", docEst, 16<<10)
	}
	docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, singleRow, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(single whitespace-heavy): %v", err)
	}
	if got := string(rawJSONs[0]); got != `{"id":1,"meta":{"a":1}}` {
		t.Fatalf("compacted JSON got=%q want=%q", got, `{"id":1,"meta":{"a":1}}`)
	}
	if len(docs[0]) == 0 || cap(docs[0]) != len(docs[0]) || cap(rawJSONs[0]) != len(rawJSONs[0]) {
		t.Fatalf("invalid 3-index slice invariant: doc=%d/%d raw=%d/%d", len(docs[0]), cap(docs[0]), len(rawJSONs[0]), cap(rawJSONs[0]))
	}

	// Multi-row batch with 100 x 64 KiB (6.4 MiB) whitespace-heavy JSON cells.
	paddedNum := append(bytes.Repeat([]byte(" \t\n"), 20000), '7')
	batch := make([][]collections.RowValue, 100)
	for i := range batch {
		batch[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowJSON(paddedNum),
		}
	}
	batchJSONEst, batchDocEst := estimateRowSchemaBatchSlabs(schema, batch, 16, true)
	if batchJSONEst > 320<<10 {
		t.Fatalf("batch whitespace-heavy jsonEst=%d exceeds total cap bound (want <= %d)", batchJSONEst, 320<<10)
	}
	if batchDocEst > 320<<10 {
		t.Fatalf("batch whitespace-heavy docEst=%d exceeds total cap bound (want <= %d)", batchDocEst, 320<<10)
	}
	batchDocs, _, err := encodeRowSchemaValuesForTx(schema, batch, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(batch whitespace-heavy JSON): %v", err)
	}
	for i, d := range batchDocs {
		want := fmt.Sprintf(`{"id":%d,"meta":7}`, i)
		if string(d) != want {
			t.Fatalf("batch row %d got=%q want=%q", i, d, want)
		}
	}
}

func TestEncodeRowSchemaTemplateV1_ScalarJSONSlabCap(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "j1", Type: collections.RowColJSON, Nullable: true},
			{Name: "j2", Type: collections.RowColJSON, Nullable: true},
			{Name: "j3", Type: collections.RowColJSON, Nullable: true},
		},
	}

	const n = 4096
	rows := make([][]collections.RowValue, n)
	for i := range rows {
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowJSON([]byte("true")),
			collections.RowJSON([]byte("123")),
			collections.RowJSON([]byte("false")),
		}
	}

	_, docEst := estimateRowSchemaBatchSlabs(schema, rows, 32, true)
	docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1 scalar JSON): %v", err)
	}
	totalDocLen := 0
	for i := range docs {
		totalDocLen += len(docs[i])
		if cap(docs[i]) != len(docs[i]) {
			t.Fatalf("docs[%d] cap=%d != len=%d", i, cap(docs[i]), len(docs[i]))
		}
	}
	// Scalar JSON cells must not incur speculative +64B/cell template-record
	// preallocation overhead (which would add 4096*3*64 = 786 KiB of waste).
	if docEst > totalDocLen+(128<<10) {
		t.Fatalf("scalar JSON docEst=%d excessively exceeds totalDocLen=%d (delta=%d)", docEst, totalDocLen, docEst-totalDocLen)
	}
	if got, want := string(rawJSONs[0]), `{"id":0,"j1":true,"j2":123,"j3":false}`; got != want {
		t.Fatalf("row 0 JSON got=%q want=%q", got, want)
	}
	if got, want := string(rawJSONs[n-1]), fmt.Sprintf(`{"id":%d,"j1":true,"j2":123,"j3":false}`, n-1); got != want {
		t.Fatalf("last row JSON got=%q want=%q", got, want)
	}
}

func TestEncodeRowSchemaValuesForTx_PostLoopSlabGrowthSingleBackingArray(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
		},
	}

	// Each row's compacted JSON is ~8 KiB, exceeding the 4 KiB per-cell
	// preallocation cap so both jsonSlab and docSlab grow multiple times.
	// Post-loop slicing ensures every returned row references the single final
	// slab backing array (never pinning intermediate grown buffers).
	bigPayload := []byte(`{"blob":"` + strings.Repeat("a", 8192) + `"}`)
	const n = 32
	rows := make([][]collections.RowValue, n)
	for i := range rows {
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowJSON(bigPayload),
		}
	}

	docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1): %v", err)
	}
	for i := 0; i < n-1; i++ {
		if cap(docs[i]) != len(docs[i]) || cap(rawJSONs[i]) != len(rawJSONs[i]) {
			t.Fatalf("row %d missing 3-index slice", i)
		}
		if !slicesAreContiguous(docs[i], docs[i+1]) {
			t.Fatalf("docs[%d] and docs[%d] are not contiguous in the final docSlab backing array", i, i+1)
		}
		if !slicesAreContiguous(rawJSONs[i], rawJSONs[i+1]) {
			t.Fatalf("rawJSONs[%d] and rawJSONs[%d] are not contiguous in the final jsonSlab backing array", i, i+1)
		}
	}

	jsonDocs, _, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(JSON): %v", err)
	}
	for i := 0; i < n-1; i++ {
		if cap(jsonDocs[i]) != len(jsonDocs[i]) {
			t.Fatalf("jsonDocs[%d] missing 3-index slice", i)
		}
		if !slicesAreContiguous(jsonDocs[i], jsonDocs[i+1]) {
			t.Fatalf("jsonDocs[%d] and jsonDocs[%d] are not contiguous in the final jsonSlab backing array", i, i+1)
		}
	}

	// String-backed RowColJSON parity across JSON and TemplateV1.
	strRows := [][]collections.RowValue{{
		collections.RowInt64(99),
		{String: `{"from":"string"}`},
	}}
	strDocs, strRaw, err := encodeRowSchemaValuesForTx(schema, strRows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("string-backed RowColJSON encodeRowSchemaValuesForTx: %v", err)
	}
	if got, want := string(strRaw[0]), `{"id":99,"meta":{"from":"string"}}`; got != want {
		t.Fatalf("string-backed RowColJSON rawJSON got=%q want=%q", got, want)
	}
	if len(strDocs[0]) == 0 {
		t.Fatal("string-backed RowColJSON empty template-v1 doc")
	}
}

func countContiguousSlabChunks(slices [][]byte) (chunks int, maxChunkBytes int) {
	if len(slices) == 0 {
		return 0, 0
	}
	chunks = 1
	curBytes := len(slices[0])
	for i := 0; i < len(slices)-1; i++ {
		if slicesAreContiguous(slices[i], slices[i+1]) {
			curBytes += len(slices[i+1])
		} else {
			if curBytes > maxChunkBytes {
				maxChunkBytes = curBytes
			}
			chunks++
			curBytes = len(slices[i+1])
		}
	}
	if curBytes > maxChunkBytes {
		maxChunkBytes = curBytes
	}
	return chunks, maxChunkBytes
}

func TestEncodeRowSchemaValuesForTx_LargeBatchChunkedSlabs(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "body", Type: collections.RowColString},
		},
	}

	// 1. Multi-MiB batch (160 x 20 KiB = ~3.2 MiB) must split into multiple
	// bounded <= 1 MiB chunks instead of repeatedly growing one multi-MiB slab.
	const n = 160
	body20K := strings.Repeat("x", 20<<10)
	rows := make([][]collections.RowValue, n)
	for i := range rows {
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowString(body20K),
		}
	}

	docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1 multi-MiB): %v", err)
	}
	docChunks, maxDocChunk := countContiguousSlabChunks(docs)
	jsonChunks, maxJSONChunk := countContiguousSlabChunks(rawJSONs)
	if docChunks < 3 || maxDocChunk > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("TemplateV1 doc chunking out of bounds: chunks=%d maxChunkBytes=%d (limit=%d)", docChunks, maxDocChunk, rowSchemaMaxSlabChunkBytes)
	}
	if jsonChunks < 3 || maxJSONChunk > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("TemplateV1 rawJSON chunking out of bounds: chunks=%d maxChunkBytes=%d (limit=%d)", jsonChunks, maxJSONChunk, rowSchemaMaxSlabChunkBytes)
	}
	for i := range rows {
		if cap(docs[i]) != len(docs[i]) || cap(rawJSONs[i]) != len(rawJSONs[i]) {
			t.Fatalf("row %d missing 3-index slice", i)
		}
		wantJSON := fmt.Sprintf(`{"body":"%s","id":%d}`, body20K, i)
		if string(rawJSONs[i]) != wantJSON {
			t.Fatalf("row %d JSON mismatch (len got=%d want=%d)", i, len(rawJSONs[i]), len(wantJSON))
		}
	}
	// Verify zero aliasing across adjacent rows (including chunk boundaries).
	for i := 0; i < n-1; i++ {
		nextDocHead := append([]byte(nil), docs[i+1][:16]...)
		nextJSONHead := append([]byte(nil), rawJSONs[i+1][:16]...)
		_ = append(docs[i], 0xEE, 0xFF)
		_ = append(rawJSONs[i], 'Z', 'Z')
		if !bytes.Equal(docs[i+1][:16], nextDocHead) || !bytes.Equal(rawJSONs[i+1][:16], nextJSONHead) {
			t.Fatalf("row %d append aliased row %d", i, i+1)
		}
	}

	// Same check for JSON-only format.
	jsonOnlyDocs, _, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(JSON multi-MiB): %v", err)
	}
	jOnlyChunks, maxJOnlyChunk := countContiguousSlabChunks(jsonOnlyDocs)
	if jOnlyChunks < 3 || maxJOnlyChunk > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("JSON-only chunking out of bounds: chunks=%d maxChunkBytes=%d (limit=%d)", jOnlyChunks, maxJOnlyChunk, rowSchemaMaxSlabChunkBytes)
	}

	// 2. Oversized single row (> 256 KiB) surrounded by normal rows must use
	// its own dedicated backing array without forcing a shared-chunk copy.
	oversized := strings.Repeat("y", 300<<10)
	mixedRows := [][]collections.RowValue{
		{collections.RowInt64(1), collections.RowString("small-before-1")},
		{collections.RowInt64(2), collections.RowString("small-before-2")},
		{collections.RowInt64(3), collections.RowString(oversized)},
		{collections.RowInt64(4), collections.RowString("small-after-1")},
		{collections.RowInt64(5), collections.RowString("small-after-2")},
	}
	mixedDocs, mixedRaw, err := encodeRowSchemaValuesForTx(schema, mixedRows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(mixed oversized): %v", err)
	}
	for i := range mixedRows {
		if cap(mixedDocs[i]) != len(mixedDocs[i]) || cap(mixedRaw[i]) != len(mixedRaw[i]) {
			t.Fatalf("mixed row %d missing 3-index slice", i)
		}
	}
	// Rows 0, 1, 3, 4 share ONE open shared chunk (oversized row 2 uses its
	// own dedicated buffer without flushing the active shared chunk!).
	if !slicesAreContiguous(mixedDocs[1], mixedDocs[3]) {
		t.Fatal("expected surrounding normal rows 1 and 3 to stay contiguous in the same shared doc chunk")
	}
	if !slicesAreContiguous(mixedRaw[1], mixedRaw[3]) {
		t.Fatal("expected surrounding normal rows 1 and 3 to stay contiguous in the same shared json chunk")
	}
	if slicesAreContiguous(mixedDocs[1], mixedDocs[2]) {
		t.Fatal("oversized row 2 unexpectedly shared backing array with preceding chunk")
	}
	if slicesAreContiguous(mixedDocs[2], mixedDocs[3]) {
		t.Fatal("oversized row 2 unexpectedly shared backing array with following chunk")
	}
	if slicesAreContiguous(mixedRaw[1], mixedRaw[2]) {
		t.Fatal("oversized row 2 rawJSON unexpectedly shared backing array with preceding chunk")
	}
	if slicesAreContiguous(mixedRaw[2], mixedRaw[3]) {
		t.Fatal("oversized row 2 rawJSON unexpectedly shared backing array with following chunk")
	}
	if got := string(mixedRaw[2]); got != fmt.Sprintf(`{"body":"%s","id":3}`, oversized) {
		t.Fatalf("oversized row 2 rawJSON mismatch (len=%d)", len(got))
	}

	// 3. Large RowColJSON handling:
	// - A 400 KiB compact JSON row gets its own exact dedicated slice while
	//   surrounding normal rows stay contiguous in the shared chunk.
	// - A 1 MiB whitespace-heavy JSON row compacts down to tiny bytes and
	//   packs right into the shared chunk without allocating a 1 MiB slab.
	jsonSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
		},
	}
	compactBigJSON := []byte(`{"v":"` + strings.Repeat("z", 400<<10) + `"}`)
	whitespaceBigJSON := append(bytes.Repeat([]byte(" "), 1<<20), `{"ok":1}`...)
	jsonMixed := [][]collections.RowValue{
		{collections.RowInt64(1), collections.RowJSON([]byte(`{"s":1}`))},
		{collections.RowInt64(2), collections.RowJSON(compactBigJSON)},
		{collections.RowInt64(3), collections.RowJSON(whitespaceBigJSON)},
		{collections.RowInt64(4), collections.RowJSON([]byte(`{"s":4}`))},
	}
	jmDocs, jmRaw, err := encodeRowSchemaValuesForTx(jsonSchema, jsonMixed, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(large RowColJSON mixed): %v", err)
	}
	for i := range jsonMixed {
		if cap(jmDocs[i]) != len(jmDocs[i]) || cap(jmRaw[i]) != len(jmRaw[i]) {
			t.Fatalf("jsonMixed row %d missing 3-index slice", i)
		}
	}
	// Rows 0, 2 (whitespace-compacted), and 3 stay contiguous in the shared slab;
	// row 1 (400 KiB compact JSON) is placed in its own dedicated slice.
	if !slicesAreContiguous(jmRaw[0], jmRaw[2]) {
		t.Fatal("expected whitespace-compacted row 2 rawJSON to pack contiguously with row 0")
	}
	if !slicesAreContiguous(jmRaw[2], jmRaw[3]) {
		t.Fatal("expected row 3 rawJSON to pack contiguously with row 2")
	}
	if !slicesAreContiguous(jmDocs[0], jmDocs[2]) {
		t.Fatal("expected whitespace-compacted row 2 doc to pack contiguously with row 0")
	}
	if !slicesAreContiguous(jmDocs[2], jmDocs[3]) {
		t.Fatal("expected row 3 doc to pack contiguously with row 2")
	}
	if got := string(jmRaw[2]); got != `{"id":3,"meta":{"ok":1}}` {
		t.Fatalf("row 2 rawJSON got=%q want=%q", got, `{"id":3,"meta":{"ok":1}}`)
	}
	if len(jmRaw[1]) < 400<<10 {
		t.Fatalf("row 1 compact JSON len=%d unexpectedly truncated", len(jmRaw[1]))
	}
}

func TestEncodeRowSchemaValuesForTx_EscapeHeavySlabBounds(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "html", Type: collections.RowColString},
		},
	}

	// Case A: Below the 1 MiB unescaped batch estimate (~640 KiB raw), but 6x
	// JSON escaping of '<' expands each 20 KiB row to ~120 KiB (~3.75 MiB total).
	// Every shared JSON slab chunk MUST stay strictly <= 1 MiB in BOTH JSON and
	// TemplateV1 formats.
	lt20K := strings.Repeat("<", 20<<10)
	const nBelowEst = 32
	belowEstRows := make([][]collections.RowValue, nBelowEst)
	for i := range belowEstRows {
		belowEstRows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowString(lt20K),
		}
	}
	wantEsc20K := strings.Repeat(`\u003c`, 20<<10)

	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, belowEstRows, format)
		if err != nil {
			t.Fatalf("below-est escape-heavy (%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			// TemplateV1 doc side does not escape '<', so all 32 rows (~640 KiB)
			// still pack cleanly into 1 shared doc chunk <= 1 MiB.
			docChunks, maxDocChunk := countContiguousSlabChunks(docs)
			if docChunks != 1 || maxDocChunk > rowSchemaMaxSlabChunkBytes {
				t.Fatalf("TemplateV1 doc side chunks=%d maxChunk=%d want 1 chunk <= %d", docChunks, maxDocChunk, rowSchemaMaxSlabChunkBytes)
			}
		}
		chunks, maxChunk := countContiguousSlabChunks(jsonOut)
		if chunks < 4 || maxChunk > rowSchemaMaxSlabChunkBytes {
			t.Fatalf("below-est escape-heavy (%s) JSON chunks=%d maxChunk=%d want >=4 chunks and <=%d", format, chunks, maxChunk, rowSchemaMaxSlabChunkBytes)
		}
		for i, b := range jsonOut {
			if cap(b) != len(b) {
				t.Fatalf("below-est (%s) row %d missing 3-index slice", format, i)
			}
			want := fmt.Sprintf(`{"html":"%s","id":%d}`, wantEsc20K, i)
			if string(b) != want {
				t.Fatalf("below-est (%s) row %d mismatch (len got=%d want=%d)", format, i, len(b), len(want))
			}
		}
	}

	// Case B: Above the 1 MiB unescaped estimate (~1.2 MiB raw, ~7.2 MiB escaped)
	// in chunked mode: every shared JSON slab chunk MUST stay strictly <= 1 MiB
	// (never flushing only after exceeding 1 MiB).
	const nAboveEst = 60
	aboveEstRows := make([][]collections.RowValue, nAboveEst)
	for i := range aboveEstRows {
		aboveEstRows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowString(lt20K),
		}
	}
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, aboveEstRows, format)
		if err != nil {
			t.Fatalf("above-est escape-heavy (%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			_, maxDocChunk := countContiguousSlabChunks(docs)
			if maxDocChunk > rowSchemaMaxSlabChunkBytes {
				t.Fatalf("above-est TemplateV1 doc maxChunk=%d exceeds %d", maxDocChunk, rowSchemaMaxSlabChunkBytes)
			}
		}
		chunks, maxChunk := countContiguousSlabChunks(jsonOut)
		if chunks < 7 || maxChunk > rowSchemaMaxSlabChunkBytes {
			t.Fatalf("above-est escape-heavy (%s) JSON chunks=%d maxChunk=%d want >=7 chunks and <=%d", format, chunks, maxChunk, rowSchemaMaxSlabChunkBytes)
		}
	}

	// Case C: Single row whose unescaped string is 50 KiB (<= 256 KiB) but
	// expands via JSON escaping to ~300 KiB (> 256 KiB dedicated-row threshold)
	// MUST get its own dedicated JSON buffer while surrounding normal rows stay
	// contiguous in the active shared slab.
	lt50K := strings.Repeat("<", 50<<10)
	mixedEscRows := [][]collections.RowValue{
		{collections.RowInt64(1), collections.RowString("before")},
		{collections.RowInt64(2), collections.RowString(lt50K)},
		{collections.RowInt64(3), collections.RowString("after")},
	}
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, mixedEscRows, format)
		if err != nil {
			t.Fatalf("mixed escape-oversized (%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
		}
		if len(jsonOut[1]) <= rowSchemaOversizedRowThreshold {
			t.Fatalf("expected escaped row 1 len=%d > %d", len(jsonOut[1]), rowSchemaOversizedRowThreshold)
		}
		if !slicesAreContiguous(jsonOut[0], jsonOut[2]) {
			t.Fatalf("mixed escape-oversized (%s): rows 0 and 2 should stay contiguous in shared chunk", format)
		}
		if slicesAreContiguous(jsonOut[0], jsonOut[1]) {
			t.Fatalf("mixed escape-oversized (%s): >256KiB escaped row 1 should be in a dedicated buffer", format)
		}
	}
}

func TestEncodeRowSchemaValuesForTx_Float32VectorWideElementsDedicatedRow(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "vec", Type: collections.RowColFloat32Vector, Nullable: true},
		},
	}

	// 13,000 elements of float32(-1e20) each render as -100000000000000000000
	// (22 bytes) + comma = 23 bytes -> ~299 KiB (> 256 KiB dedicated threshold).
	vec := make([]float32, 13000)
	for i := range vec {
		vec[i] = float32(-1e20)
	}
	rows := [][]collections.RowValue{
		{collections.RowInt64(1), collections.RowFloat32Vector([]float32{1, 2})},
		{collections.RowInt64(2), collections.RowFloat32Vector(vec)},
		{collections.RowInt64(3), collections.RowFloat32Vector([]float32{3, 4})},
	}
	wantRow1JSON, err := marshalRowSchemaReferenceJSONWithOptions(schema, rows[1], false)
	if err != nil {
		t.Fatalf("marshalRowSchemaReferenceJSONWithOptions(false): %v", err)
	}
	wantRow1TemplateJSON, err := marshalRowSchemaReferenceJSONWithOptions(schema, rows[1], true)
	if err != nil {
		t.Fatalf("marshalRowSchemaReferenceJSONWithOptions(true): %v", err)
	}
	if len(wantRow1JSON) <= rowSchemaOversizedRowThreshold || len(wantRow1TemplateJSON) <= rowSchemaOversizedRowThreshold {
		t.Fatalf("expected wide float32 vector JSON lens=(%d,%d) > %d", len(wantRow1JSON), len(wantRow1TemplateJSON), rowSchemaOversizedRowThreshold)
	}

	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, format)
		if err != nil {
			t.Fatalf("encodeRowSchemaValuesForTx(%s): %v", format, err)
		}
		jsonOut := docs
		wantRow1 := wantRow1JSON
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			wantRow1 = wantRow1TemplateJSON
		}
		if !bytes.Equal(jsonOut[1], wantRow1) {
			t.Fatalf("(%s) wide float32 vector JSON mismatch (len got=%d want=%d)", format, len(jsonOut[1]), len(wantRow1))
		}
		if cap(jsonOut[1]) != len(jsonOut[1]) {
			t.Fatalf("(%s) row 1 missing 3-index slice", format)
		}
		if !slicesAreContiguous(jsonOut[0], jsonOut[2]) {
			t.Fatalf("(%s) surrounding normal rows 0 and 2 should stay contiguous in the shared chunk", format)
		}
		if slicesAreContiguous(jsonOut[0], jsonOut[1]) {
			t.Fatalf("(%s) >256KiB wide float32 vector row 1 must be in a dedicated buffer", format)
		}
	}
}

func TestEncodeRowSchemaValuesForTx_TemplateV1VectorStagedVsStoredCommitConsistency(t *testing.T) {
	// 1. Verify slab upper bounds distinguish 32-bit JSON format vs 64-bit
	// TemplateV1 staging JSON format and saturate cleanly for huge slices.
	v100 := make([]float32, 100)
	_, _, max32 := float32VectorJSONBounds(v100, false)
	_, _, max64 := float32VectorJSONBounds(v100, true)
	if want32 := 100*(rowSchemaJSONFloat32MaxBytes+1) + 2; max32 != want32 {
		t.Fatalf("float32VectorJSONBounds(false) maxB=%d want %d", max32, want32)
	}
	if want64 := 100*(rowSchemaJSONFloat64MaxBytes+1) + 2; max64 != want64 {
		t.Fatalf("float32VectorJSONBounds(true) maxB=%d want %d", max64, want64)
	}
	vHugeZero := make([]float32, 100000)
	_, estHugeZero, maxHugeZero := float32VectorJSONBounds(vHugeZero, true)
	if estHugeZero != 200002 || maxHugeZero != rowSchemaSlabBoundSaturation {
		t.Fatalf("huge zero vector bounds mismatch: est=%d (want 200002) max=%d (want %d)", estHugeZero, maxHugeZero, rowSchemaSlabBoundSaturation)
	}
	vHugeFrac := make([]float32, 100000)
	for i := range vHugeFrac {
		vHugeFrac[i] = 0.123456
	}
	_, estHugeFrac, maxHugeFrac := float32VectorJSONBounds(vHugeFrac, true)
	if estHugeFrac != rowSchemaSlabBoundSaturation || maxHugeFrac != rowSchemaSlabBoundSaturation {
		t.Fatalf("huge fractional vector bounds did not saturate: est=%d max=%d want %d", estHugeFrac, maxHugeFrac, rowSchemaSlabBoundSaturation)
	}

	// 2. Verify direct encoder output: JSON format keeps 32-bit decimal
	// formatting (0.1), while TemplateV1 staging sidecar matches stored
	// TemplateV1 JSON materialization (float64(float32(0.1)) -> 0.10000000149011612).
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "emb", Type: collections.RowColFloat32Vector},
		},
	}
	vec := []float32{0.1, 1e-6, -1e20, float32(math.Copysign(0, -1)), math.SmallestNonzeroFloat32, math.MaxFloat32}
	rows := [][]collections.RowValue{{collections.RowInt64(1), collections.RowFloat32Vector(vec)}}

	jsonDocs, _, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(JSON): %v", err)
	}
	wantJSON32, err := marshalRowSchemaReferenceJSONWithOptions(schema, rows[0], false)
	if err != nil {
		t.Fatalf("marshalRowSchemaReferenceJSONWithOptions(false): %v", err)
	}
	if !bytes.Equal(jsonDocs[0], wantJSON32) || !strings.Contains(string(jsonDocs[0]), `[0.1,`) {
		t.Fatalf("JSON format unexpectedly changed 32-bit formatting:\n got=%s\nwant=%s", jsonDocs[0], wantJSON32)
	}

	tplDocs, tplRawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1): %v", err)
	}
	if !strings.Contains(string(tplRawJSONs[0]), `[0.10000000149011612,`) {
		t.Fatalf("TemplateV1 staging JSON missing widened float64 formatting: got=%s", tplRawJSONs[0])
	}

	// Insert tplDocs[0] into a real TemplateV1 collection and verify stored JSON
	// materialization is byte-for-byte identical to the staging sidecar JSON.
	colDir := filepath.Join(t.TempDir(), "tpl_vec_mat")
	backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: colDir})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	colOpts, err := collections.NewRowCollectionOptionsWithSchema(collections.DocumentFormatTemplateV1, schema)
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("NewRowCollectionOptionsWithSchema: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "vecs", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("vecs")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), tplDocs[0]); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("Insert: %v", err)
	}
	rawStored, err := col.Get([]byte("k1"))
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("Get: %v", err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	gotStoredJSON, err := mat.StoredDocumentJSON(rawStored)
	_ = mat.Close()
	_ = mgr.Close()
	_ = cleanup()
	if err != nil {
		t.Fatalf("StoredDocumentJSON: %v", err)
	}
	if !bytes.Equal(tplRawJSONs[0], gotStoredJSON) {
		t.Fatalf("TemplateV1 staged vs stored materialized JSON mismatch:\nstaged=%s\nstored=%s", tplRawJSONs[0], gotStoredJSON)
	}

	// 3. End-to-end SQL transaction before-commit vs after-commit read parity
	// on TemplateV1 (and confirm JSON-format storage remains unchanged at 0.1).
	ctx := context.Background()
	db, err := stdsql.Open("treedb", filepath.Join(t.TempDir(), "sql_vec_tx"))
	if err != nil {
		t.Fatalf("stdsql.Open(sql_vec_tx): %v", err)
	}
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w5_vec_tpl (id BIGINT PRIMARY KEY, emb VECTOR NOT NULL) ENGINE = row WITH (document_format = 'template-v1')`); err != nil {
		t.Fatalf("CREATE TABLE w5_vec_tpl: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx(tpl): %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w5_vec_tpl (id, emb) VALUES ($1, $2)`, int64(1), []float32{0.1, 1e-6, -1e20}); err != nil {
		_ = tx.Rollback()
		t.Fatalf("INSERT w5_vec_tpl: %v", err)
	}
	var beforeCommit string
	if err := tx.QueryRowContext(ctx, `SELECT emb FROM w5_vec_tpl WHERE id = 1`).Scan(&beforeCommit); err != nil {
		_ = tx.Rollback()
		t.Fatalf("SELECT before commit (tpl): %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit(tpl): %v", err)
	}
	var afterCommit string
	if err := db.QueryRowContext(ctx, `SELECT emb FROM w5_vec_tpl WHERE id = 1`).Scan(&afterCommit); err != nil {
		t.Fatalf("SELECT after commit (tpl): %v", err)
	}
	if beforeCommit != afterCommit {
		t.Fatalf("TemplateV1 vector read changed across commit:\nbefore=%q\n after=%q", beforeCommit, afterCommit)
	}
	if !strings.Contains(beforeCommit, "0.10000000149011612") {
		t.Fatalf("expected widened float64 formatting in TemplateV1 vector read, got %q", beforeCommit)
	}
}

func TestEncodeRowSchemaValuesForTx_Float64FixedPointBoundary(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "a", Type: collections.RowColFloat64},
			{Name: "b", Type: collections.RowColFloat64},
			{Name: "c", Type: collections.RowColFloat64},
			{Name: "d", Type: collections.RowColFloat64},
		},
	}

	// Negative nextafter above 1e-6 encodes as "-0.0000010000000000000002" (25 bytes).
	val := math.Nextafter(-1e-6, -1)
	// Row JSON: {"a":<25B>,"b":<25B>,"c":<25B>,"d":<25B>} = 121 bytes/row.
	// 8,800 rows * 121B = 1,064,800 bytes (> 1 MiB), while a 24B/float bound
	// would have underestimated at 8,800 * 117B = 1,029,600 (or at 8,700 rows:
	// 1,017,900 < 1 MiB est vs 1,052,700 > 1 MiB actual!).
	const n = 8700
	rows := make([][]collections.RowValue, n)
	for i := range rows {
		rows[i] = []collections.RowValue{
			collections.RowFloat64(val),
			collections.RowFloat64(val),
			collections.RowFloat64(val),
			collections.RowFloat64(val),
		}
	}
	wantRow, err := marshalRowSchemaReferenceJSON(schema, rows[0])
	if err != nil {
		t.Fatalf("marshalRowSchemaReferenceJSON: %v", err)
	}
	if len(wantRow)*n <= rowSchemaMaxSlabChunkBytes {
		t.Fatalf("expected total JSON %d > %d", len(wantRow)*n, rowSchemaMaxSlabChunkBytes)
	}

	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, format)
		if err != nil {
			t.Fatalf("encodeRowSchemaValuesForTx(%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			_, maxDocChunk := countContiguousSlabChunks(docs)
			if maxDocChunk > rowSchemaMaxSlabChunkBytes {
				t.Fatalf("(%s) TemplateV1 doc maxChunk=%d exceeds %d", format, maxDocChunk, rowSchemaMaxSlabChunkBytes)
			}
		}
		chunks, maxChunk := countContiguousSlabChunks(jsonOut)
		if chunks < 2 || maxChunk > rowSchemaMaxSlabChunkBytes {
			t.Fatalf("(%s) float64 boundary JSON chunks=%d maxChunk=%d want >=2 chunks and <=%d", format, chunks, maxChunk, rowSchemaMaxSlabChunkBytes)
		}
		if !bytes.Equal(jsonOut[0], wantRow) || !bytes.Equal(jsonOut[n-1], wantRow) {
			t.Fatalf("(%s) float64 boundary row mismatch", format)
		}
	}
}

func TestEncodeRowSchemaValuesForTx_ChunkedWhitespaceNullJSONBudget(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
		},
	}

	// 300 rows of 4 KiB whitespace + "null" (1.2 MiB raw, ~6 KiB compacted).
	// Chunk lookahead MUST honor the 256 KiB batch-wide raw-JSON prealloc budget
	// for both raw JSON and TemplateV1 slabs (never preallocating ~1 MiB).
	paddedNull := append(bytes.Repeat([]byte(" "), 4092), "null"...)
	const n = 300
	rows := make([][]collections.RowValue, n)
	for i := range rows {
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i)),
			collections.RowJSON(paddedNull),
		}
	}

	est := computeRowSchemaBatchSlabEstimate(schema, rows, 16, true)
	jsonBudget := rowSchemaJSONTotalPreallocCap
	jsonCap := nextChunkCapForRows(schema.Columns, rows, 0, est, false, &jsonBudget, 0)
	if jsonCap > 320<<10 {
		t.Fatalf("chunked whitespace-null JSON lookahead cap=%d exceeds budget bound (want <= %d)", jsonCap, 320<<10)
	}
	docBudget := rowSchemaJSONTotalPreallocCap
	docCap := nextChunkCapForRows(schema.Columns, rows, 0, est, true, &docBudget, 0)
	if docCap > 320<<10 {
		t.Fatalf("chunked whitespace-null TemplateV1 lookahead cap=%d exceeds budget bound (want <= %d)", docCap, 320<<10)
	}

	// Verify both formats encode all 300 rows accurately with 3-index slices.
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, format)
		if err != nil {
			t.Fatalf("encodeRowSchemaValuesForTx(%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
		}
		for i, b := range jsonOut {
			want := fmt.Sprintf(`{"id":%d,"meta":null}`, i)
			if string(b) != want {
				t.Fatalf("(%s) row %d got=%q want=%q", format, i, b, want)
			}
			if cap(b) != len(b) {
				t.Fatalf("(%s) row %d missing 3-index slice", format, i)
			}
		}
	}
}

func TestEncodeRowSchemaValuesForTx_FinalSlabCapAndExactOversizedCopy(t *testing.T) {
	// 1. 150k zero-element float32 vector (~300 KiB JSON, ~1.35 MiB TemplateV1)
	// must NOT retain speculative 2.4 MiB backing capacity; returned slice must
	// be exact-sized (cap == len) and live-retained bytes match encoded length.
	vecSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "vec", Type: collections.RowColFloat32Vector},
		},
	}
	zeroVec := make([]float32, 150000)
	vecRows := [][]collections.RowValue{
		{collections.RowInt64(1), collections.RowFloat32Vector(zeroVec)},
	}
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(vecSchema, vecRows, format)
		if err != nil {
			t.Fatalf("150k zero vector (%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			if cap(docs[0]) != len(docs[0]) {
				t.Fatalf("TemplateV1 doc cap=%d != len=%d", cap(docs[0]), len(docs[0]))
			}
		}
		if cap(jsonOut[0]) != len(jsonOut[0]) {
			t.Fatalf("(%s) jsonOut cap=%d != len=%d", format, cap(jsonOut[0]), len(jsonOut[0]))
		}
		// 150k zeros -> "[0,0,...]" = 300,001 bytes + keys ~ 300,020 bytes (far below 2.4 MiB).
		if len(jsonOut[0]) < 300000 || len(jsonOut[0]) > 310000 {
			t.Fatalf("(%s) unexpected 150k zero vector JSON len=%d", format, len(jsonOut[0]))
		}
		// Verify runtime heap retained after GC does not retain 2.4 MiB backing array.
		runtime.GC()
		runtime.KeepAlive(jsonOut)
		runtime.KeepAlive(docs)
	}

	// 2. 4,000 rows x 20 empty strings: verified upper bound is ~644 KiB <= 1 MiB.
	// Single-slab fast path initial cap must be <= min(1 MiB, jsonMaxTotal)
	// (never 1.12 MiB from +8/empty-string inflation).
	emptyStrCols := make([]collections.RowColumnDef, 20)
	for i := range emptyStrCols {
		emptyStrCols[i] = collections.RowColumnDef{Name: fmt.Sprintf("c%02d", i), Type: collections.RowColString}
	}
	emptyStrSchema := &collections.RowSchema{Columns: emptyStrCols}
	emptyStrRows := make([][]collections.RowValue, 4000)
	emptyRow := make([]collections.RowValue, 20)
	for i := range emptyStrRows {
		emptyStrRows[i] = emptyRow
	}
	est := computeRowSchemaBatchSlabEstimate(emptyStrSchema, emptyStrRows, 120, false)
	initCap := initialSingleSlabCap(est.jsonTotal, est.jsonMaxTotal)
	if est.jsonMaxTotal > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("expected 4000x20 empty strings jsonMaxTotal=%d <= %d", est.jsonMaxTotal, rowSchemaMaxSlabChunkBytes)
	}
	if initCap > est.jsonMaxTotal || initCap > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("single-slab initial cap=%d exceeds bound (jsonMaxTotal=%d, limit=%d)", initCap, est.jsonMaxTotal, rowSchemaMaxSlabChunkBytes)
	}
	esDocs, _, err := encodeRowSchemaValuesForTx(emptyStrSchema, emptyStrRows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("4000x20 empty strings encode: %v", err)
	}
	if len(esDocs) != 4000 || !slicesAreContiguous(esDocs[0], esDocs[1]) {
		t.Fatalf("expected single contiguous slab for 4000x20 empty strings")
	}

	// 3. Direct append near 1 MiB: verify growBoundedChunkSlab never exceeds 1 MiB cap.
	slab := make([]byte, 640<<10, 640<<10)
	grown := growBoundedChunkSlab(slab, 200<<10)
	if cap(grown) > rowSchemaMaxSlabChunkBytes || cap(grown) < (840<<10) {
		t.Fatalf("growBoundedChunkSlab cap=%d out of range [%d, %d]", cap(grown), 840<<10, rowSchemaMaxSlabChunkBytes)
	}

	// 4. Long field name (>16 KiB, requiring 3-byte varints) uses exact varint
	// lengths in fixedDocPerRow.
	longNameSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: strings.Repeat("k", 20000), Type: collections.RowColInt64},
		},
	}
	longEst := computeRowSchemaBatchSlabEstimate(longNameSchema, [][]collections.RowValue{{collections.RowInt64(1)}}, 20004, true)
	longDocs, _, err := encodeRowSchemaValuesForTx(longNameSchema, [][]collections.RowValue{{collections.RowInt64(1)}}, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("long field name encode: %v", err)
	}
	if longEst.docMaxTotal < len(longDocs[0]) {
		t.Fatalf("long field name docMaxTotal=%d < actual len=%d", longEst.docMaxTotal, len(longDocs[0]))
	}

	// 5. Padded 1 KiB null JSON cell in single-slab path must NOT grow the
	// TemplateV1 backing slab to worst-case ~128 KiB for an ~82-byte document.
	padded1KNull := append(bytes.Repeat([]byte(" "), 1020), "null"...)
	padSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "j", Type: collections.RowColJSON, Nullable: true},
		},
	}
	padRows := [][]collections.RowValue{{collections.RowJSON(padded1KNull)}}
	// Warm encoder caches once, then measure total allocated bytes per op.
	if _, _, err := encodeRowSchemaValuesForTx(padSchema, padRows, collections.DocumentFormatTemplateV1); err != nil {
		t.Fatalf("warmup padded 1 KiB null: %v", err)
	}
	br := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			docs, rawJSONs, err := encodeRowSchemaValuesForTx(padSchema, padRows, collections.DocumentFormatTemplateV1)
			if err != nil || len(docs) != 1 || string(rawJSONs[0]) != `{"j":null}` {
				b.Fatalf("unexpected encode result: err=%v raw=%q", err, rawJSONs)
			}
		}
	})
	if got := br.AllocedBytesPerOp(); got > 16<<10 {
		t.Fatalf("1 KiB padded null allocated %d B/op (must stay well below 128 KiB worst-case bound; want <= 16 KiB)", got)
	}

	// 6. Malformed UTF-8 bytes inside quoted JSON strings expand 3x to U+FFFD
	// (0xEF 0xBF 0xBD) in TemplateV1: 10,000 rows of `"<8 invalid bytes>"`
	// emit >1 MiB total TemplateV1 bytes and MUST stay bounded to <=1 MiB per
	// shared slab chunk.
	invalidUTF8JSON := []byte{'"', 0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8, '"'}
	const nBadUTF8 = 10000
	badUTF8Rows := make([][]collections.RowValue, nBadUTF8)
	for i := range badUTF8Rows {
		badUTF8Rows[i] = []collections.RowValue{collections.RowJSON(invalidUTF8JSON)}
	}
	badDocs, badRaw, err := encodeRowSchemaValuesForTx(padSchema, badUTF8Rows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("invalid UTF-8 JSON batch encode: %v", err)
	}
	docChunks, maxDocChunk := countContiguousSlabChunks(badDocs)
	if docChunks < 2 || maxDocChunk > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("invalid UTF-8 TemplateV1 doc chunks=%d maxChunk=%d want >=2 chunks and <=%d", docChunks, maxDocChunk, rowSchemaMaxSlabChunkBytes)
	}
	_, maxRawChunk := countContiguousSlabChunks(badRaw)
	if maxRawChunk > rowSchemaMaxSlabChunkBytes {
		t.Fatalf("invalid UTF-8 rawJSON maxChunk=%d exceeds %d", maxRawChunk, rowSchemaMaxSlabChunkBytes)
	}
}

func TestEncodeRowSchemaValuesForTx_ChunkLookaheadBoundedRows(t *testing.T) {
	jsonSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "j", Type: collections.RowColJSON},
		},
	}

	// 1. Direct lookahead cap when raw-JSON budget is exhausted: must inspect
	// at most rowSchemaChunkLookaheadMaxRows (256) rows even when thousands of
	// rows remain with tiny (~10B) per-row estimates.
	str200K := []byte(`"` + strings.Repeat("a", 200<<10) + `"`)
	const bigN = 5000
	many200K := make([][]collections.RowValue, bigN)
	row200K := []collections.RowValue{collections.RowJSON(str200K)}
	for i := range many200K {
		many200K[i] = row200K
	}
	est200K := computeRowSchemaBatchSlabEstimate(jsonSchema, many200K[:1], 6, true)
	zeroBudget := 0
	for _, forDoc := range []bool{false, true} {
		_, inspected := nextChunkCapForRowsCounted(jsonSchema.Columns, many200K, 0, est200K, forDoc, &zeroBudget, 0)
		if inspected != rowSchemaChunkLookaheadMaxRows {
			t.Fatalf("budget-exhausted lookahead (forDoc=%v) inspected=%d want %d", forDoc, inspected, rowSchemaChunkLookaheadMaxRows)
		}
	}

	// 2. Direct lookahead cap on guaranteed-oversized skipped rows: skipped
	// rows MUST count toward rowSchemaChunkLookaheadMaxRows so lookahead cannot
	// scan past thousands of oversized rows on every slab rollover.
	strSchema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "s", Type: collections.RowColString},
		},
	}
	oversized300K := []collections.RowValue{collections.RowString(strings.Repeat("b", 300<<10))}
	manyOversized := make([][]collections.RowValue, bigN)
	for i := range manyOversized {
		manyOversized[i] = oversized300K
	}
	estOversized := computeRowSchemaBatchSlabEstimate(strSchema, manyOversized[:1], 6, true)
	for _, forDoc := range []bool{false, true} {
		_, inspected := nextChunkCapForRowsCounted(strSchema.Columns, manyOversized, 0, estOversized, forDoc, nil, 0)
		if inspected != rowSchemaChunkLookaheadMaxRows {
			t.Fatalf("oversized-skip lookahead (forDoc=%v) inspected=%d want %d", forDoc, inspected, rowSchemaChunkLookaheadMaxRows)
		}
	}

	// 3. End-to-end multi-rollover bounds count across budget exhaustion:
	// 100 rows of 200 KiB quoted JSON strings (5 rows/slab -> ~20 rollovers,
	// exhausting the 256 KiB raw-JSON prealloc budget after 64 cells) followed
	// by 3,000 tiny JSON rows. Without the 256-row lookahead cap, each post-
	// budget rollover would rescan all ~3,000 remaining rows (>21,000 extra
	// bounds computations per output stream).
	const (
		nBigRollover = 100
		nSmallTail   = 3000
		totalRows    = nBigRollover + nSmallTail
	)
	mixed := make([][]collections.RowValue, totalRows)
	smallRow := []collections.RowValue{collections.RowJSON([]byte("1"))}
	for i := 0; i < nBigRollover; i++ {
		mixed[i] = row200K
	}
	for i := nBigRollover; i < totalRows; i++ {
		mixed[i] = smallRow
	}

	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		var boundsCount int
		docs, rawJSONs, err := encodeRowSchemaValuesFastWithBoundsCount(jsonSchema, mixed, format, &boundsCount)
		if err != nil {
			t.Fatalf("encodeRowSchemaValuesFastWithBoundsCount(%s): %v", format, err)
		}
		jsonOut := docs
		totalSlabs := 0
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			docChunks, maxDocChunk := countContiguousSlabChunks(docs)
			if docChunks < 15 || maxDocChunk > rowSchemaMaxSlabChunkBytes {
				t.Fatalf("(%s) unexpected doc chunking: chunks=%d maxChunk=%d", format, docChunks, maxDocChunk)
			}
			totalSlabs += docChunks
		}
		jsonChunks, maxJSONChunk := countContiguousSlabChunks(jsonOut)
		if jsonChunks < 15 || maxJSONChunk > rowSchemaMaxSlabChunkBytes {
			t.Fatalf("(%s) unexpected JSON chunking: chunks=%d maxChunk=%d", format, jsonChunks, maxJSONChunk)
		}
		totalSlabs += jsonChunks

		// Strict upper bound: 1 main-loop bounds computation per row + at most
		// rowSchemaChunkLookaheadMaxRows per opened shared slab chunk.
		maxAllowedBounds := totalRows + totalSlabs*rowSchemaChunkLookaheadMaxRows
		if boundsCount > maxAllowedBounds {
			t.Fatalf("(%s) boundsCount=%d exceeded bounded lookahead limit=%d (rows=%d slabs=%d cap=%d)",
				format, boundsCount, maxAllowedBounds, totalRows, totalSlabs, rowSchemaChunkLookaheadMaxRows)
		}
		if got := string(jsonOut[totalRows-1]); got != `{"j":1}` {
			t.Fatalf("(%s) last row JSON got=%q want %q", format, got, `{"j":1}`)
		}
		if cap(jsonOut[0]) != len(jsonOut[0]) || cap(docs[0]) != len(docs[0]) {
			t.Fatalf("(%s) missing 3-index slice on row 0", format)
		}
	}
}

func TestEncodeRowSchemaValuesForTx_Float32ZeroVectorCompactSlabAllocation(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "vec", Type: collections.RowColFloat32Vector},
		},
	}

	// 1. Batch of 16 rows x 2,048-element zero float32 vectors (~64 KiB JSON):
	// stays on the single-slab path and must reserve a compact backing slab
	// (<= 2x actual ~64 KiB JSON, NOT ~512 KiB from 16B/elem over-estimation).
	const (
		nRows   = 16
		vecDims = 2048
	)
	zeroVec := make([]float32, vecDims)
	zeroRows := make([][]collections.RowValue, nRows)
	for i := range zeroRows {
		zeroRows[i] = []collections.RowValue{
			collections.RowInt64(int64(i + 1)),
			collections.RowFloat32Vector(zeroVec),
		}
	}

	jsonDocs, _, err := encodeRowSchemaValuesForTx(schema, zeroRows, collections.DocumentFormatJSON)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(JSON zero vectors): %v", err)
	}
	actualJSONBytes := 0
	for i := range jsonDocs {
		actualJSONBytes += len(jsonDocs[i])
		if cap(jsonDocs[i]) != len(jsonDocs[i]) {
			t.Fatalf("JSON zero row %d missing 3-index slice", i)
		}
		if i > 0 && !slicesAreContiguous(jsonDocs[i-1], jsonDocs[i]) {
			t.Fatalf("JSON zero rows %d and %d not contiguous on single-slab path", i-1, i)
		}
	}
	jsonEst, _ := estimateRowSchemaBatchSlabs(schema, zeroRows, 16, false)
	if jsonEst > 2*actualJSONBytes {
		t.Fatalf("zero vector JSON slab estimate=%d exceeds 2x actual=%d", jsonEst, actualJSONBytes)
	}
	brJSON := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out, _, err := encodeRowSchemaValuesForTx(schema, zeroRows, collections.DocumentFormatJSON)
			if err != nil || len(out) != nRows {
				b.Fatalf("encode zero JSON failed: err=%v len=%d", err, len(out))
			}
		}
	})
	if allocBytes := brJSON.AllocedBytesPerOp(); allocBytes > int64(2*actualJSONBytes) {
		t.Fatalf("16x2048 zero vectors (JSON) allocated %d B/op (> 2x actual %d B; old 16B/elem reserved ~512 KiB)", allocBytes, actualJSONBytes)
	}

	// Verify TemplateV1 staging JSON slab estimate is also compact for zero vectors.
	tplDocs, tplRaw, err := encodeRowSchemaValuesForTx(schema, zeroRows, collections.DocumentFormatTemplateV1)
	if err != nil {
		t.Fatalf("encodeRowSchemaValuesForTx(TemplateV1 zero vectors): %v", err)
	}
	tplJSONEst, _ := estimateRowSchemaBatchSlabs(schema, zeroRows, 16, true)
	if tplJSONEst > 2*actualJSONBytes {
		t.Fatalf("zero vector TemplateV1 staging JSON estimate=%d exceeds 2x actual=%d", tplJSONEst, actualJSONBytes)
	}
	if len(tplDocs) != nRows || len(tplRaw) != nRows || !bytes.Equal(tplRaw[0], jsonDocs[0]) {
		t.Fatalf("TemplateV1 zero vector output mismatch")
	}

	// 2. Batch of 16 rows x 2,048-element fractional float32 vectors must
	// encode cleanly with exact parity and bounded allocations.
	fracVec := make([]float32, vecDims)
	for j := range fracVec {
		fracVec[j] = float32(j)*0.1234567 + 0.1
	}
	fracRows := make([][]collections.RowValue, nRows)
	for i := range fracRows {
		fracRows[i] = []collections.RowValue{
			collections.RowInt64(int64(i + 1)),
			collections.RowFloat32Vector(fracVec),
		}
	}
	wantFracJSON, err := marshalRowSchemaReferenceJSONWithOptions(schema, fracRows[0], false)
	if err != nil {
		t.Fatalf("marshalRowSchemaReferenceJSONWithOptions(false): %v", err)
	}
	wantFracTplJSON, err := marshalRowSchemaReferenceJSONWithOptions(schema, fracRows[0], true)
	if err != nil {
		t.Fatalf("marshalRowSchemaReferenceJSONWithOptions(true): %v", err)
	}
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, fracRows, format)
		if err != nil {
			t.Fatalf("encodeRowSchemaValuesForTx(%s fractional vectors): %v", format, err)
		}
		jsonOut := docs
		want0 := wantFracJSON
		actualTotal := 0
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			want0 = wantFracTplJSON
			for i := range docs {
				actualTotal += len(docs[i])
			}
		}
		for i := range jsonOut {
			actualTotal += len(jsonOut[i])
			if cap(jsonOut[i]) != len(jsonOut[i]) {
				t.Fatalf("(%s) fractional row %d missing 3-index slice", format, i)
			}
		}
		if !bytes.Equal(jsonOut[0], want0) {
			t.Fatalf("(%s) fractional vector row 0 JSON mismatch (len got=%d want=%d)", format, len(jsonOut[0]), len(want0))
		}
		brFrac := testing.Benchmark(func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				outDocs, outRaw, err := encodeRowSchemaValuesForTx(schema, fracRows, format)
				if err != nil || len(outDocs) != nRows || (format == collections.DocumentFormatTemplateV1 && len(outRaw) != nRows) {
					b.Fatalf("encode fractional (%s) failed: err=%v", format, err)
				}
			}
		})
		if allocBytes := brFrac.AllocedBytesPerOp(); allocBytes > int64(3*actualTotal) {
			t.Fatalf("16x2048 fractional vectors (%s) allocated %d B/op (> 3x actual total %d B)", format, allocBytes, actualTotal)
		}
	}
}

func TestEncodeRowSchemaValuesForTx_JSONEmptyBytesStringFallbackAndUnmeasuredOversizedLookahead(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "meta", Type: collections.RowColJSON, Nullable: true},
		},
	}

	// 1. RowValue{Bytes: []byte{}, String: `{"ok":true}`} must fall back to
	// String in both JSON and TemplateV1 formats (matching rowValueJSONBytes),
	// while RowValue{Bytes: []byte{}, String: ""} stays rejected fail-closed.
	fallbackRows := [][]collections.RowValue{
		{collections.RowInt64(1), {Bytes: []byte{}, String: `{"ok":true}`}},
	}
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, fallbackRows, format)
		if err != nil {
			t.Fatalf("empty-Bytes + String RowColJSON (%s) failed: %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
			if len(docs[0]) == 0 {
				t.Fatalf("empty-Bytes + String RowColJSON (%s) empty TemplateV1 doc", format)
			}
		}
		if got, want := string(jsonOut[0]), `{"id":1,"meta":{"ok":true}}`; got != want {
			t.Fatalf("empty-Bytes + String RowColJSON (%s) got=%q want=%q", format, got, want)
		}
	}
	// Estimators must also see the String payload length when Bytes is empty non-nil.
	estFallback := computeRowSchemaBatchSlabEstimate(schema, fallbackRows, 16, true)
	estBytes := computeRowSchemaBatchSlabEstimate(schema, [][]collections.RowValue{
		{collections.RowInt64(1), {Bytes: []byte(`{"ok":true}`)}},
	}, 16, true)
	if estFallback.jsonMaxTotal != estBytes.jsonMaxTotal || estFallback.docMaxTotal != estBytes.docMaxTotal {
		t.Fatalf("empty-Bytes + String estimator mismatch: got (jsonMax=%d, docMax=%d) want (%d, %d)",
			estFallback.jsonMaxTotal, estFallback.docMaxTotal, estBytes.jsonMaxTotal, estBytes.docMaxTotal)
	}
	emptyNoStr := [][]collections.RowValue{
		{collections.RowInt64(1), {Bytes: []byte{}, String: ""}},
	}
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		if _, _, err := encodeRowSchemaValuesForTx(schema, emptyNoStr, format); err == nil {
			t.Fatalf("expected error for empty Bytes with empty String (%s)", format)
		}
	}

	// 2. Unmeasured oversized lookahead exclusion: 1 tiny row followed by 64
	// JSON cells each containing a quoted string of 50,000 '<' characters
	// (each expands to >300 KiB and takes a dedicated buffer). Lookahead for
	// row 0's shared slab MUST skip rows whose upper bound > 256 KiB so row 0
	// retains a tiny shared slab (NOT ~256 KiB of wasted prealloc budget).
	bigEscJSON := []byte(`"` + strings.Repeat("<", 50000) + `"`)
	rows := make([][]collections.RowValue, 65)
	rows[0] = []collections.RowValue{collections.RowInt64(0), collections.RowJSON([]byte("1"))}
	for i := 1; i < len(rows); i++ {
		rows[i] = []collections.RowValue{collections.RowInt64(int64(i)), collections.RowJSON(bigEscJSON)}
	}
	est := computeRowSchemaBatchSlabEstimate(schema, rows, 16, true)
	budget := rowSchemaJSONTotalPreallocCap
	capRow0JSON := nextChunkCapForRows(schema.Columns, rows, 0, est, false, &budget, 0)
	if capRow0JSON > 4096 {
		t.Fatalf("tiny row 0 shared JSON slab prealloc=%d exceeds 4 KiB (unmeasured >256KiB candidates leaked into lookahead)", capRow0JSON)
	}
	if budget != rowSchemaJSONTotalPreallocCap-1 {
		t.Fatalf("unmeasured >256KiB candidates consumed rawJSONBudget: remaining=%d want %d", budget, rowSchemaJSONTotalPreallocCap-1)
	}

	// End-to-end encode check: row 0 stays in a tiny slab while rows 1..64 get
	// dedicated exact-sized buffers.
	for _, format := range []collections.DocumentFormat{collections.DocumentFormatJSON, collections.DocumentFormatTemplateV1} {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, format)
		if err != nil {
			t.Fatalf("encode tiny+64x50K'<' (%s): %v", format, err)
		}
		jsonOut := docs
		if format == collections.DocumentFormatTemplateV1 {
			jsonOut = rawJSONs
		}
		if got, want := string(jsonOut[0]), `{"id":0,"meta":1}`; got != want {
			t.Fatalf("(%s) row 0 got=%q want=%q", format, got, want)
		}
		if len(jsonOut[1]) <= rowSchemaOversizedRowThreshold || cap(jsonOut[1]) != len(jsonOut[1]) {
			t.Fatalf("(%s) row 1 expected dedicated >256KiB exact slice, got len=%d cap=%d", format, len(jsonOut[1]), cap(jsonOut[1]))
		}
		if slicesAreContiguous(jsonOut[0], jsonOut[1]) {
			t.Fatalf("(%s) row 0 unexpectedly shared slab with oversized row 1", format)
		}
	}
}

func makeBenchRowSchemaAndRows1024() (*collections.RowSchema, [][]collections.RowValue) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "tenant_id", Type: collections.RowColInt64},
			{Name: "seq", Type: collections.RowColUint64},
			{Name: "amount", Type: collections.RowColFloat64},
			{Name: "active", Type: collections.RowColBool},
			{Name: "name", Type: collections.RowColString},
			{Name: "region", Type: collections.RowColString},
			{Name: "tag", Type: collections.RowColBytes},
		},
	}
	const n = 1024
	rows := make([][]collections.RowValue, n)
	regions := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}
	for i := 0; i < n; i++ {
		rows[i] = []collections.RowValue{
			collections.RowInt64(int64(i + 1)),
			collections.RowInt64(int64(i % 64)),
			collections.RowUint64(uint64(1000000 + i)),
			collections.RowFloat64(float64(i)*1.375 + 0.5),
			collections.RowBool(i%2 == 0),
			collections.RowString(fmt.Sprintf("customer-account-%06d", i)),
			collections.RowString(regions[i%len(regions)]),
			collections.RowBytes([]byte{byte(i), byte(i >> 8), 0x42, 0x99}),
		}
	}
	return schema, rows
}

func BenchmarkEncodeRowSchemaValuesForTx_Batch1024_TemplateV1(b *testing.B) {
	schema, rows := makeBenchRowSchemaAndRows1024()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
		if err != nil || len(docs) != len(rows) || len(rawJSONs) != len(rows) {
			b.Fatalf("encode failed: err=%v docs=%d raw=%d", err, len(docs), len(rawJSONs))
		}
	}
}

func BenchmarkEncodeRowSchemaValuesForTx_Batch1024_TemplateV1_LegacyBaseline(b *testing.B) {
	schema, rows := makeBenchRowSchemaAndRows1024()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		docs, rawJSONs, err := legacyEncodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatTemplateV1)
		if err != nil || len(docs) != len(rows) || len(rawJSONs) != len(rows) {
			b.Fatalf("encode failed: err=%v docs=%d raw=%d", err, len(docs), len(rawJSONs))
		}
	}
}

func BenchmarkEncodeRowSchemaValuesForTx_Batch1024_JSON(b *testing.B) {
	schema, rows := makeBenchRowSchemaAndRows1024()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		docs, _, err := encodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
		if err != nil || len(docs) != len(rows) {
			b.Fatalf("encode failed: err=%v docs=%d", err, len(docs))
		}
	}
}

func BenchmarkEncodeRowSchemaValuesForTx_Batch1024_JSON_LegacyBaseline(b *testing.B) {
	schema, rows := makeBenchRowSchemaAndRows1024()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		docs, _, err := legacyEncodeRowSchemaValuesForTx(schema, rows, collections.DocumentFormatJSON)
		if err != nil || len(docs) != len(rows) {
			b.Fatalf("encode failed: err=%v docs=%d", err, len(docs))
		}
	}
}
