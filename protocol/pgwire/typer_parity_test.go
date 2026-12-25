package pgwire

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func describeStmtOIDs(t *testing.T, c *pgClient, name, sql string, clientOIDs []uint32) ([]uint32, []colDesc) {
	t.Helper()
	c.writeParse(name, sql, clientOIDs)
	c.writeDescribe('S', name)
	c.writeSync()
	expectMsg(t, c, respParseComplete)

	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) < 2 {
		t.Fatalf("Describe(%s) param desc = %q %v %v", name, typ, payload, err)
	}
	n := int(binary.BigEndian.Uint16(payload[0:2]))
	if len(payload) != 2+4*n {
		t.Fatalf("Describe(%s) param payload len = %d, want %d", name, len(payload), 2+4*n)
	}
	paramOIDs := make([]uint32, n)
	for i := range paramOIDs {
		paramOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i:])
	}

	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("Describe(%s) row desc = %q %v %v", name, typ, payload, err)
	}
	cols := parseRowDescription(payload)
	expectMsg(t, c, respReadyForQuery)
	return paramOIDs, cols
}

func TestPGWire_TyperParity(t *testing.T) {
	// Unit-level overflow flag checks: MayOverflowInt64 -> OIDText in wire mode, OIDInt8 in param mode.
	addExpr := &tdbsql.BinaryExpr{
		Op:    query.OpAdd,
		Left:  &tdbsql.LiteralExpr{Val: query.Int64Value(1)},
		Right: &tdbsql.LiteralExpr{Val: query.Int64Value(0)},
	}
	if got := inferExprOID(addExpr, nil); got != OIDText {
		t.Fatalf("inferExprOID(1+0) = %d, want OIDText(%d)", got, OIDText)
	}
	if got := inferParamExprOID(addExpr, nil); got != OIDInt8 {
		t.Fatalf("inferParamExprOID(1+0) = %d, want OIDInt8(%d)", got, OIDInt8)
	}
	coalesceAdd := &tdbsql.FuncExpr{
		Name: "COALESCE",
		Args: []tdbsql.Expr{addExpr, &tdbsql.LiteralExpr{Val: query.Int64Value(0)}},
	}
	if got := inferExprOID(coalesceAdd, nil); got != OIDText {
		t.Fatalf("inferExprOID(COALESCE(1+0, 0)) = %d, want OIDText(%d)", got, OIDText)
	}
	if got := inferParamExprOID(coalesceAdd, nil); got != OIDInt8 {
		t.Fatalf("inferParamExprOID(COALESCE(1+0, 0)) = %d, want OIDInt8(%d)", got, OIDInt8)
	}
	bigU64 := &tdbsql.LiteralExpr{Val: query.Uint64Value(math.MaxInt64 + 1)}
	if got := inferExprOID(bigU64, nil); got != OIDText {
		t.Fatalf("inferExprOID(uint64 > MaxInt64) = %d, want OIDText(%d)", got, OIDText)
	}
	if got := inferParamExprOID(bigU64, nil); got != OIDInt8 {
		t.Fatalf("inferParamExprOID(uint64 > MaxInt64) = %d, want OIDInt8(%d)", got, OIDInt8)
	}
	negOID := &tdbsql.UnaryExpr{Op: query.OpNeg, Child: &tdbsql.FuncExpr{Name: "pg_my_temp_schema"}}
	if got := inferExprOID(negOID, nil); got != OIDInt8 {
		t.Fatalf("inferExprOID(-pg_my_temp_schema()) = %d, want OIDInt8(%d)", got, OIDInt8)
	}
	absOID := &tdbsql.FuncExpr{Name: "ABS", Args: []tdbsql.Expr{&tdbsql.ParamExpr{Index: 0}}}
	if got := inferExprOID(absOID, &selectSchemaScope{paramOIDs: []uint32{OIDOID}}); got != OIDInt8 {
		t.Fatalf("inferExprOID(ABS($1::oid)) = %d, want OIDInt8(%d)", got, OIDInt8)
	}

	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`CREATE TABLE tp_items (
			id BIGINT PRIMARY KEY,
			vc_arr VARCHAR[],
			d DATE,
			ts TIMESTAMP,
			tstz TIMESTAMPTZ,
			u UUID,
			docs JSONB[],
			doc JSONB
		)`,
		`INSERT INTO tp_items (id, vc_arr, d, ts, tstz, u, docs, doc) VALUES (
			1,
			'{"a","b"}',
			'2026-12-21',
			'2026-12-21 12:34:56',
			'2026-12-21 12:34:56+00',
			'01234567-89ab-cdef-0123-456789abcdef',
			ARRAY['{"a":1}'::jsonb, '{"b":2}'::jsonb],
			'{"k":"v"}'::jsonb
		)`,
	} {
		if res := c.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %+v", q, res.err)
		}
	}

	// 1. Describe result OIDs: _text/_varchar aliases, varchar[] + '{}', version()/split_part(),
	//    temporal expressions (incl. COALESCE/CASE/NULLIF/MIN/MAX/window), and JSON/JSONB[] window parity (#840).
	descCases := []struct {
		name    string
		sql     string
		wantOID uint32
	}{
		{"text_underscore_alias", `SELECT CAST('{a,b}' AS _text)`, OIDTextArray},
		{"pg_catalog_text_alias", `SELECT CAST('{a,b}' AS pg_catalog._text)`, OIDTextArray},
		{"varchar_underscore_alias", `SELECT CAST('{a,b}' AS _varchar)`, OIDVarcharArray},
		{"pg_catalog_varchar_alias", `SELECT CAST('{a,b}' AS pg_catalog._varchar)`, OIDVarcharArray},
		{"case_varchar_alias", `SELECT CASE WHEN true THEN CAST('{a}' AS _varchar) ELSE '{}' END`, OIDVarcharArray},
		{"coalesce_varchar_alias", `SELECT COALESCE(CAST('{a}' AS _varchar), '{}')`, OIDVarcharArray},
		{"nullif_varchar_alias", `SELECT NULLIF(CAST('{a}' AS _varchar), '{}')`, OIDVarcharArray},
		{"case_mixed_varchar_text_alias", `SELECT CASE WHEN true THEN CAST('{a}' AS _varchar) ELSE CAST('{b}' AS _text) END`, OIDTextArray},
		{"coalesce_vc_arr_empty", `SELECT COALESCE(vc_arr, '{}') FROM tp_items`, OIDVarcharArray},
		{"case_vc_arr_empty", `SELECT CASE WHEN id = 1 THEN vc_arr ELSE '{}' END FROM tp_items`, OIDVarcharArray},
		{"version_text", `SELECT version()`, OIDText},
		{"split_part_text", `SELECT split_part('a,b,c', ',', 2)`, OIDText},
		{"coalesce_add_overflow_wire", `SELECT COALESCE(1+0, 0)`, OIDText},
		{"date_cast", `SELECT '2026-12-21'::date`, OIDDate},
		{"timestamp_cast", `SELECT '2026-12-21 12:34:56'::timestamp`, OIDTimestamp},
		{"timestamptz_cast", `SELECT '2026-12-21 12:34:56+00'::timestamptz`, OIDTimestamptz},
		{"date_coalesce", `SELECT COALESCE(d, NULL) FROM tp_items`, OIDDate},
		{"timestamp_case", `SELECT CASE WHEN id = 1 THEN ts ELSE NULL END FROM tp_items`, OIDTimestamp},
		{"timestamptz_nullif", `SELECT NULLIF(tstz, NULL) FROM tp_items`, OIDTimestamptz},
		{"date_min", `SELECT MIN(d) FROM tp_items`, OIDDate},
		{"timestamp_max", `SELECT MAX(ts) FROM tp_items`, OIDTimestamp},
		{"timestamptz_window", `SELECT FIRST_VALUE(tstz) OVER (ORDER BY id) FROM tp_items`, OIDTimestamptz},
		{"jsonb_array_window", `SELECT FIRST_VALUE(docs) OVER (ORDER BY id) FROM tp_items`, OIDJSONBArray},
		{"jsonb_scalar_window", `SELECT FIRST_VALUE(doc) OVER (ORDER BY id) FROM tp_items`, OIDJSONB},
	}
	for _, tc := range descCases {
		_, cols := describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(cols) != 1 || cols[0].OID != tc.wantOID {
			t.Fatalf("%s (%s): RowDescription = %+v, want single col OID %d", tc.name, tc.sql, cols, tc.wantOID)
		}
	}

	// 2. ParameterDescription OID inference for migrated #825 items.
	paramCases := []struct {
		name       string
		sql        string
		clientOIDs []uint32
		wantParams []uint32
		wantCols   []uint32
	}{
		{
			name:       "array_parse_ident_param",
			sql:        `SELECT ARRAY[parse_ident($1)]`,
			wantParams: []uint32{OIDText},
			wantCols:   []uint32{OIDTextArray},
		},
		{
			name:       "array_parse_ident_strict_param",
			sql:        `SELECT ARRAY[parse_ident($1, $2)]`,
			wantParams: []uint32{OIDText, OIDBool},
			wantCols:   []uint32{OIDTextArray},
		},
		{
			name:       "coalesce_typed_int4",
			sql:        `SELECT COALESCE($1::int4, $2)`,
			wantParams: []uint32{0, OIDInt4},
			wantCols:   []uint32{OIDInt4},
		},
		{
			name:       "coalesce_typed_uuid",
			sql:        `SELECT COALESCE($1::uuid, $2)`,
			wantParams: []uint32{OIDUUID, OIDUUID},
			wantCols:   []uint32{OIDUUID},
		},
		{
			name:       "coalesce_typed_timestamptz",
			sql:        `SELECT COALESCE($1::timestamptz, $2)`,
			wantParams: []uint32{0, OIDTimestamptz},
			wantCols:   []uint32{OIDTimestamptz},
		},
		{
			name:       "coalesce_vc_arr_param",
			sql:        `SELECT COALESCE(vc_arr, $1) FROM tp_items`,
			wantParams: []uint32{OIDVarcharArray},
			wantCols:   []uint32{OIDVarcharArray},
		},
		{
			name:       "coalesce_untyped_param_and_lit",
			sql:        `SELECT COALESCE($1, 'fallback')`,
			wantParams: []uint32{0},
			wantCols:   []uint32{OIDText},
		},
		{
			name:       "client_oid_immutable",
			sql:        `SELECT COALESCE(u, $1) FROM tp_items`,
			clientOIDs: []uint32{OIDText},
			wantParams: []uint32{OIDText},
			wantCols:   []uint32{OIDText},
		},
	}
	for _, tc := range paramCases {
		gotParams, gotCols := describeStmtOIDs(t, c, "tpp_"+tc.name, tc.sql, tc.clientOIDs)
		if !slices.Equal(gotParams, tc.wantParams) {
			t.Fatalf("%s (%s): paramOIDs = %v, want %v", tc.name, tc.sql, gotParams, tc.wantParams)
		}
		if len(gotCols) != len(tc.wantCols) {
			t.Fatalf("%s (%s): cols = %+v, want OIDs %v", tc.name, tc.sql, gotCols, tc.wantCols)
		}
		for i, wantOID := range tc.wantCols {
			if gotCols[i].OID != wantOID {
				t.Fatalf("%s (%s): col[%d].OID = %d, want %d", tc.name, tc.sql, i, gotCols[i].OID, wantOID)
			}
		}
	}

	// Verify ARRAY[parse_ident($1)] executes cleanly with binary bind.
	rows := execBoundRows(t, c, "tpp_array_parse_ident_param", []int16{FormatBinary}, [][]byte{[]byte("public.tp_items")})
	if len(rows) != 1 || rows[0][0] != "{{public,tp_items}}" {
		t.Fatalf("ARRAY[parse_ident($1)] binary bind = %v, want [[{{public,tp_items}}]]", rows)
	}

	// 3. Binary Bind for non-ANY array parameters: INSERT into VARCHAR[] and COALESCE(vc_arr, $1) (PR #889 cross-file HIGH).
	encodeBinaryVarcharArray := func(vals []string) []byte {
		if len(vals) == 0 {
			buf := make([]byte, 12)
			binary.BigEndian.PutUint32(buf[8:12], OIDVarchar)
			return buf
		}
		total := 12 + 8
		for _, s := range vals {
			total += 4 + len(s)
		}
		buf := make([]byte, total)
		binary.BigEndian.PutUint32(buf[0:4], 1)
		binary.BigEndian.PutUint32(buf[4:8], 0)
		binary.BigEndian.PutUint32(buf[8:12], OIDVarchar)
		binary.BigEndian.PutUint32(buf[12:16], uint32(len(vals)))
		binary.BigEndian.PutUint32(buf[16:20], 1)
		off := 20
		for _, s := range vals {
			binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(s)))
			copy(buf[off+4:], s)
			off += 4 + len(s)
		}
		return buf
	}

	c.writeParse("tp_ins_vc_arr", `INSERT INTO tp_items (id, vc_arr) VALUES ($1, $2)`, nil)
	c.writeDescribe('S', "tp_ins_vc_arr")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 10 {
		t.Fatalf("Describe(tp_ins_vc_arr) param desc = %q %v %v", typ, payload, err)
	}
	insOIDs := []uint32{binary.BigEndian.Uint32(payload[2:6]), binary.BigEndian.Uint32(payload[6:10])}
	if !slices.Equal(insOIDs, []uint32{OIDInt8, OIDVarcharArray}) {
		t.Fatalf("tp_ins_vc_arr param OIDs = %v, want [%d %d]", insOIDs, OIDInt8, OIDVarcharArray)
	}
	expectMsg(t, c, respNoData)
	expectMsg(t, c, respReadyForQuery)

	var id2 [8]byte
	binary.BigEndian.PutUint64(id2[:], 2)
	c.writeBind("", "tp_ins_vc_arr", []int16{FormatBinary, FormatBinary}, [][]byte{id2[:], encodeBinaryVarcharArray([]string{"x", "y z"})}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err != nil {
		t.Fatalf("binary INSERT into VARCHAR[] failed: %+v", res.err)
	}
	res := c.simpleQuery(`SELECT vc_arr FROM tp_items WHERE id = 2`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != `{x,"y z"}` {
		t.Fatalf("SELECT inserted VARCHAR[] = (%q, %v), want {x,\"y z\"}", res.rows, res.err)
	}

	if r := c.simpleQuery(`INSERT INTO tp_items (id, vc_arr) VALUES (3, NULL)`); r.err != nil {
		t.Fatalf("INSERT NULL vc_arr: %+v", r.err)
	}
	gotParams, gotCols := describeStmtOIDs(t, c, "tp_coalesce_vc_null", `SELECT COALESCE(vc_arr, $1) FROM tp_items WHERE id = 3`, nil)
	if !slices.Equal(gotParams, []uint32{OIDVarcharArray}) || len(gotCols) != 1 || gotCols[0].OID != OIDVarcharArray {
		t.Fatalf("COALESCE(vc_arr, $1) describe = (params=%v, cols=%+v), want params=[1015] colOID=1015", gotParams, gotCols)
	}
	rows = execBoundRows(t, c, "tp_coalesce_vc_null", []int16{FormatBinary}, [][]byte{encodeBinaryVarcharArray([]string{"fallback", "a,b"})})
	if len(rows) != 1 || rows[0][0] != `{fallback,"a,b"}` {
		t.Fatalf("binary COALESCE(vc_arr, $1) on NULL = %v, want [[{fallback,\"a,b\"}]]", rows)
	}

	// Verify temporal binary array decoding (DATE[], TIMESTAMP[], TIMESTAMPTZ[]).
	var dateArr [12 + 8 + 8]byte
	binary.BigEndian.PutUint32(dateArr[0:4], 1)
	binary.BigEndian.PutUint32(dateArr[8:12], 0) // exercise arrayOID fallback
	binary.BigEndian.PutUint32(dateArr[12:16], 1)
	binary.BigEndian.PutUint32(dateArr[16:20], 1)
	binary.BigEndian.PutUint32(dateArr[20:24], 4)
	binary.BigEndian.PutUint32(dateArr[24:28], 1) // 2000-01-02
	if txt, err := decodePGArrayBinaryToText(dateArr[:], OIDDateArray); err != nil || string(txt) != "{2000-01-02}" {
		t.Fatalf("decodePGArrayBinaryToText(OIDDateArray) = (%q, %v), want ({2000-01-02}, nil)", txt, err)
	}
	var tsArr [12 + 8 + 12]byte
	binary.BigEndian.PutUint32(tsArr[0:4], 1)
	binary.BigEndian.PutUint32(tsArr[8:12], 0)
	binary.BigEndian.PutUint32(tsArr[12:16], 1)
	binary.BigEndian.PutUint32(tsArr[16:20], 1)
	binary.BigEndian.PutUint32(tsArr[20:24], 8)
	binary.BigEndian.PutUint64(tsArr[24:32], 0) // 2000-01-01 00:00:00
	if txt, err := decodePGArrayBinaryToText(tsArr[:], OIDTimestampArray); err != nil || string(txt) != `{"2000-01-01 00:00:00"}` {
		t.Fatalf("decodePGArrayBinaryToText(OIDTimestampArray) = (%q, %v), want ({\"2000-01-01 00:00:00\"}, nil)", txt, err)
	}
	if txt, err := decodePGArrayBinaryToText(tsArr[:], OIDTimestamptzArray); err != nil || string(txt) != `{"2000-01-01 00:00:00+00"}` {
		t.Fatalf("decodePGArrayBinaryToText(OIDTimestamptzArray) = (%q, %v), want ({\"2000-01-01 00:00:00+00\"}, nil)", txt, err)
	}

	// 4. NUMERIC[] retains OIDText parameter fallback until binary numeric decoding exists (PR #889 PRRT_kwDOWSOVKs7HLYCh).
	numArrDef := collections.RowColumnDef{Name: "num_arr", Type: collections.RowColJSON, DeclaredType: "NUMERIC[]", ArrayElementType: "NUMERIC"}
	if got := rowColDefToOID(numArrDef); got != OIDNumericArray {
		t.Fatalf("rowColDefToOID(NUMERIC[]) = %d, want OIDNumericArray(%d)", got, OIDNumericArray)
	}
	if got := rowColDefToParamOID(numArrDef); got != OIDText {
		t.Fatalf("rowColDefToParamOID(NUMERIC[]) = %d, want OIDText(%d)", got, OIDText)
	}
	if res := c.simpleQuery(`CREATE TABLE tp_num_arr (id BIGINT PRIMARY KEY, num_arr NUMERIC[])`); res.err != nil {
		t.Fatalf("CREATE TABLE tp_num_arr: %+v", res.err)
	}
	c.writeParse("tp_ins_num_arr", `INSERT INTO tp_num_arr (id, num_arr) VALUES ($1, $2)`, nil)
	c.writeDescribe('S', "tp_ins_num_arr")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 10 {
		t.Fatalf("Describe(tp_ins_num_arr) param desc = %q %v %v", typ, payload, err)
	}
	numInsOIDs := []uint32{binary.BigEndian.Uint32(payload[2:6]), binary.BigEndian.Uint32(payload[6:10])}
	if !slices.Equal(numInsOIDs, []uint32{OIDInt8, OIDText}) {
		t.Fatalf("tp_ins_num_arr param OIDs = %v, want [%d %d]", numInsOIDs, OIDInt8, OIDText)
	}
	expectMsg(t, c, respNoData)
	expectMsg(t, c, respReadyForQuery)
	gotParams, gotCols = describeStmtOIDs(t, c, "tp_coalesce_num_arr", `SELECT COALESCE(num_arr, $1) FROM tp_num_arr`, nil)
	if !slices.Equal(gotParams, []uint32{OIDText}) {
		t.Fatalf("COALESCE(num_arr, $1) paramOIDs = %v, want [%d]", gotParams, OIDText)
	}
	_, gotCols = describeStmtOIDs(t, c, "tp_coalesce_num_arr_lit", `SELECT COALESCE(num_arr, '{}') FROM tp_num_arr`, nil)
	if len(gotCols) != 1 || gotCols[0].OID != OIDNumericArray {
		t.Fatalf("COALESCE(num_arr, '{}') cols = %+v, want colOID=%d", gotCols, OIDNumericArray)
	}
	// Derived table and CTE projections must also retain OIDText parameter fallback for NUMERIC[] (PR #889 PRRT_kwDOWSOVKs7HLkTC).
	if r := c.simpleQuery(`INSERT INTO tp_num_arr (id, num_arr) VALUES (1, NULL)`); r.err != nil {
		t.Fatalf("INSERT tp_num_arr NULL: %+v", r.err)
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"derived_num_arr", `SELECT COALESCE(s.num_arr, $1) FROM (SELECT num_arr FROM tp_num_arr) s`},
		{"cte_num_arr", `WITH c AS (SELECT num_arr FROM tp_num_arr) SELECT COALESCE(c.num_arr, $1) FROM c`},
	} {
		gotParams, _ = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if !slices.Equal(gotParams, []uint32{OIDText}) {
			t.Fatalf("%s (%s) paramOIDs = %v, want [%d]", tc.name, tc.sql, gotParams, OIDText)
		}
		rows = execBoundRows(t, c, "tp_"+tc.name, []int16{FormatText}, [][]byte{[]byte("{1.5,2.5}")})
		if len(rows) != 1 || rows[0][0] != "{1.5,2.5}" {
			t.Fatalf("%s bind = %v, want [[{1.5,2.5}]]", tc.name, rows)
		}
	}
	_, gotCols = describeStmtOIDs(t, c, "tp_derived_num_arr_lit", `SELECT COALESCE(s.num_arr, '{}') FROM (SELECT num_arr FROM tp_num_arr) s`, nil)
	if len(gotCols) != 1 || gotCols[0].OID != OIDNumericArray {
		t.Fatalf("derived COALESCE(s.num_arr, '{}') cols = %+v, want colOID=%d", gotCols, OIDNumericArray)
	}

	// 5. Binary result format fails closed (0A000) for all unsupported array OIDs incl. OIDUUIDArray (PR #889 PRRT_kwDOWSOVKs7HLkTL).
	gotParams, gotCols = describeStmtOIDs(t, c, "tp_coalesce_uuid_arr_bin", `SELECT COALESCE($1, '{}')`, []uint32{OIDUUIDArray})
	if !slices.Equal(gotParams, []uint32{OIDUUIDArray}) || len(gotCols) != 1 || gotCols[0].OID != OIDUUIDArray {
		t.Fatalf("COALESCE($1::uuid[], '{}') describe = (params=%v, cols=%+v), want OIDUUIDArray(%d)", gotParams, gotCols, OIDUUIDArray)
	}
	c.writeBind("", "tp_coalesce_uuid_arr_bin", []int16{FormatBinary}, [][]byte{nil}, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err == nil || res.err.Code != SQLStateFeatureNotSupported {
		t.Fatalf("COALESCE($1::uuid[], '{}') binary result = %+v, want SQLSTATE %s", res, SQLStateFeatureNotSupported)
	}
	// Non-array string payload under OIDNameArray also fails closed in appendEncodedQueryValueBinary.
	if _, err := appendEncodedQueryValueBinary(nil, query.StringValue("{public}"), OIDNameArray); err == nil {
		t.Fatalf("expected 0A000 for string payload under OIDNameArray in binary mode")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateFeatureNotSupported {
		t.Fatalf("OIDNameArray string binary err = %v, want PGError %s", err, SQLStateFeatureNotSupported)
	}

	// 6. Array text encoding emits PG array syntax {...} for all PG array OIDs (PR #889 PRRT_kwDOWSOVKs7HL2B6).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
		wantVal string
	}{
		{"array_int8", `SELECT ARRAY[1,2]`, OIDInt8Array, "{1,2}"},
		{"array_nested_int8", `SELECT ARRAY[ARRAY[1,2],ARRAY[3,4]]`, OIDInt8Array, "{{1,2},{3,4}}"},
		{"array_bool", `SELECT ARRAY[true,false]`, OIDBoolArray, "{true,false}"},
		{"array_jsonb", `SELECT ARRAY[jsonb_build_object('a',1)]`, OIDJSONBArray, `{"{\"a\":1}"}`},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s (%s) cols = %+v, want OID %d", tc.name, tc.sql, gotCols, tc.wantOID)
		}
		rows = execBoundRows(t, c, "tp_"+tc.name, nil, nil)
		if len(rows) != 1 || rows[0][0] != tc.wantVal {
			t.Fatalf("%s (%s) rows = %v, want [[%q]]", tc.name, tc.sql, rows, tc.wantVal)
		}
	}

	// 7. CASE mixing untyped string literal and typed numeric/bool branch encodes binary cleanly (PR #889 PRRT_kwDOWSOVKs7HL2B-).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
		wantBin []byte
	}{
		{"case_str_int_true", `SELECT CASE WHEN true THEN '42' ELSE 1 END`, OIDInt8, binary.BigEndian.AppendUint64(nil, 42)},
		{"case_str_int_false", `SELECT CASE WHEN false THEN '42' ELSE 1 END`, OIDInt8, binary.BigEndian.AppendUint64(nil, 1)},
		{"case_str_bool_true", `SELECT CASE WHEN true THEN 'true' ELSE false END`, OIDBool, []byte{1}},
		{"case_str_bool_false", `SELECT CASE WHEN false THEN 'true' ELSE false END`, OIDBool, []byte{0}},
		{"case_str_float_true", `SELECT CASE WHEN true THEN '3.5' ELSE 1.0 END`, OIDFloat8, binary.BigEndian.AppendUint64(nil, math.Float64bits(3.5))},
		{"case_str_bytea_true", `SELECT CASE WHEN true THEN '\x4142' ELSE 'fallback'::bytea END`, OIDBytea, []byte{0x41, 0x42}},
		{"case_str_bytea_false", `SELECT CASE WHEN false THEN '\x4142' ELSE 'fallback'::bytea END`, OIDBytea, []byte("fallback")},
		{"case_str_oid_true", `SELECT CASE WHEN true THEN '42' ELSE 1::oid END`, OIDOID, binary.BigEndian.AppendUint32(nil, 42)},
		{"case_str_oid_false", `SELECT CASE WHEN false THEN '42' ELSE 1::oid END`, OIDOID, binary.BigEndian.AppendUint32(nil, 1)},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s (%s) cols = %+v, want OID %d", tc.name, tc.sql, gotCols, tc.wantOID)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		res := c.readUntilReady(t)
		if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || !slices.Equal(res.rows[0][0], tc.wantBin) {
			t.Fatalf("%s (%s) binary = (rows=%x, err=%v), want %x", tc.name, tc.sql, res.rows, res.err, tc.wantBin)
		}
	}
	c.parseStmt(t, "tp_case_str_int_bad", `SELECT CASE WHEN true THEN 'not_an_int' ELSE 1 END`, nil)
	c.writeBind("", "tp_case_str_int_bad", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err == nil || res.err.Code != SQLStateInvalidTextRepr {
		t.Fatalf("case_str_int_bad binary = %+v, want SQLSTATE %s", res, SQLStateInvalidTextRepr)
	}
	// Invalid bytea hex string and invalid oid string in CASE fail cleanly with 22P02.
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"case_str_bytea_bad", `SELECT CASE WHEN true THEN '\xzz' ELSE 'fallback'::bytea END`},
		{"case_str_oid_bad", `SELECT CASE WHEN true THEN 'bad_oid' ELSE 1::oid END`},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		if res := c.readUntilReady(t); res.err == nil || res.err.Code != SQLStateInvalidTextRepr {
			t.Fatalf("%s binary = %+v, want SQLSTATE %s", tc.name, res, SQLStateInvalidTextRepr)
		}
	}

	// 8. Text-format validation/coercion for mixed untyped CASE and COALESCE branches (PR #889 PRRT_kwDOWSOVKs7HMSq7).
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"case_text_int_ok", `SELECT CASE WHEN true THEN '42' ELSE 1 END`, "42"},
		{"case_text_bool_ok", `SELECT CASE WHEN true THEN 'true' ELSE false END`, "t"},
		{"case_text_bytea_ok", `SELECT CASE WHEN true THEN '\x4142' ELSE 'fallback'::bytea END`, `\x4142`},
		{"coalesce_text_int_ok", `SELECT COALESCE(NULL::int, '42')`, "42"},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		res := c.readUntilReady(t)
		if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != tc.want {
			t.Fatalf("%s text = (rows=%q, err=%v), want [[%q]]", tc.name, res.rows, res.err, tc.want)
		}
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"case_text_int_bad", `SELECT CASE WHEN true THEN 'not_an_int' ELSE 1 END`},
		{"case_text_bool_bad", `SELECT CASE WHEN true THEN 'not_a_bool' ELSE false END`},
		{"case_text_bytea_bad", `SELECT CASE WHEN true THEN '\xzz' ELSE 'fallback'::bytea END`},
		{"coalesce_text_int_bad", `SELECT COALESCE(NULL::int, 'not_an_int')`},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if res := c.readUntilReady(t); res.err == nil || res.err.Code != SQLStateInvalidTextRepr {
			t.Fatalf("%s text = %+v, want SQLSTATE %s", tc.name, res, SQLStateInvalidTextRepr)
		}
	}

	// 9. BYTEA[] preserves hex-encoded elements without base64 corruption (PR #889 PRRT_kwDOWSOVKs7HMSrF).
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"array_bytea_single", `SELECT ARRAY['abc'::bytea]`, `{"\\x616263"}`},
		{"array_bytea_nested", `SELECT ARRAY[ARRAY['abc'::bytea], ARRAY['def'::bytea]]`, `{{"\\x616263"},{"\\x646566"}}`},
		{"array_bytea_null", `SELECT ARRAY['abc'::bytea, NULL]`, `{"\\x616263",NULL}`},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != OIDByteaArray {
			t.Fatalf("%s cols = %+v, want OIDByteaArray(%d)", tc.name, gotCols, OIDByteaArray)
		}
		rows = execBoundRows(t, c, "tp_"+tc.name, nil, nil)
		if len(rows) != 1 || rows[0][0] != tc.want {
			t.Fatalf("%s rows = %v, want [[%q]]", tc.name, rows, tc.want)
		}
	}
	if got, err := appendEncodedQueryValueText(nil, query.ArrayValue([]query.Value{query.BytesValue([]byte("abc"))}), OIDByteaArray); err != nil || string(got) != `{"\\x616263"}` {
		t.Fatalf("appendEncodedQueryValueText(BYTEA[]) = (%q, %v), want ({\"\\\\x616263\"}, nil)", got, err)
	}

	// 10. Overflow-boundary array inference preserves OIDText in Describe mode while keeping OIDInt8Array in param mode (PR #889 PRRT_kwDOWSOVKs7HMSrN).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
	}{
		{"array_overflow_add", `SELECT ARRAY[9223372036854775807 + 1]`, OIDText},
		{"array_overflow_nested", `SELECT ARRAY[ARRAY[9223372036854775807 + 1]]`, OIDText},
		{"array_overflow_u64", `SELECT ARRAY[18446744073709551615]`, OIDText},
		{"array_safe_int", `SELECT ARRAY[1, 2]`, OIDInt8Array},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s (%s) cols = %+v, want OID %d", tc.name, tc.sql, gotCols, tc.wantOID)
		}
	}
	overflowArrExpr := &tdbsql.ArrayExpr{Elements: []tdbsql.Expr{addExpr}}
	if got := inferExprOID(overflowArrExpr, nil); got != OIDText {
		t.Fatalf("inferExprOID(ARRAY[1+0]) = %d, want OIDText(%d)", got, OIDText)
	}
	if got := inferParamExprOID(overflowArrExpr, nil); got != OIDInt8Array {
		t.Fatalf("inferParamExprOID(ARRAY[1+0]) = %d, want OIDInt8Array(%d)", got, OIDInt8Array)
	}

	// 11. Array element validation rejects invalid string leaves on both driver and direct query.Value paths (PR #889 PRRT_kwDOWSOVKs7HMuGM).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
		want    string
	}{
		{"arr_valid_int_str", `SELECT ARRAY[1, '2']`, OIDInt8Array, "{1,2}"},
		{"arr_valid_bool_str", `SELECT ARRAY[true, 'false']`, OIDBoolArray, "{true,false}"},
		{"arr_valid_date_str", `SELECT ARRAY['2025-01-01', '2025-01-02'::date]`, OIDDateArray, "{2025-01-01,2025-01-02}"},
		{"arr_valid_jsonb_str", `SELECT ARRAY['{"a":1}', jsonb_build_object('b', 2)]`, OIDJSONBArray, `{"{\"a\":1}","{\"b\":2}"}`},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s cols = %+v, want OID %d", tc.name, gotCols, tc.wantOID)
		}
		rows = execBoundRows(t, c, "tp_"+tc.name, nil, nil)
		if len(rows) != 1 || rows[0][0] != tc.want {
			t.Fatalf("%s rows = %v, want [[%q]]", tc.name, rows, tc.want)
		}
	}
	for _, tc := range []struct {
		name     string
		sql      string
		wantCode string
	}{
		{"arr_bad_int_str", `SELECT ARRAY[1, 'bad']`, SQLStateInvalidTextRepr},
		{"arr_bad_bool_str", `SELECT ARRAY[true, 'bad']`, SQLStateInvalidTextRepr},
		{"arr_bad_date_str", `SELECT ARRAY['bad', '2025-01-01'::date]`, "22007"},
		{"arr_bad_jsonb_str", `SELECT ARRAY['bad', jsonb_build_object('a', 1)]`, SQLStateInvalidTextRepr},
		{"arr_bad_uuid_str", `SELECT ARRAY['bad', '01234567-89ab-cdef-0123-456789abcdef'::uuid]`, SQLStateInvalidTextRepr},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if res := c.readUntilReady(t); res.err == nil || res.err.Code != tc.wantCode {
			t.Fatalf("%s = %+v, want SQLSTATE %s", tc.name, res, tc.wantCode)
		}
	}
	// Direct query.Value array path also validates element leaves.
	badIntQV := query.ArrayValue([]query.Value{query.Int64Value(1), query.StringValue("bad")})
	if _, err := appendEncodedQueryValueText(nil, badIntQV, OIDInt8Array); err == nil {
		t.Fatalf("expected 22P02 for direct query.Value ARRAY[1, 'bad'] under OIDInt8Array")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateInvalidTextRepr {
		t.Fatalf("direct query.Value ARRAY[1, 'bad'] err = %v, want PGError %s", err, SQLStateInvalidTextRepr)
	}
	badJSONQV := query.ArrayValue([]query.Value{query.StringValue("bad")})
	if _, err := appendEncodedQueryValueText(nil, badJSONQV, OIDJSONBArray); err == nil {
		t.Fatalf("expected 22P02 for direct query.Value invalid JSON under OIDJSONBArray")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateInvalidTextRepr {
		t.Fatalf("direct query.Value invalid JSON err = %v, want PGError %s", err, SQLStateInvalidTextRepr)
	}

	// 12. Temporal, UUID, JSON/JSONB, and NUMERIC CASE/COALESCE text validation (PR #889 PRRT_kwDOWSOVKs7HMuGQ).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
		want    string
	}{
		{"case_date_ok", `SELECT CASE WHEN true THEN '2025-01-01' ELSE '2025-01-02'::date END`, OIDDate, "2025-01-01"},
		{"case_ts_ok", `SELECT CASE WHEN true THEN '2025-01-01 12:34:56' ELSE '2025-01-02 00:00:00'::timestamp END`, OIDTimestamp, "2025-01-01 12:34:56"},
		{"case_tstz_ok", `SELECT CASE WHEN true THEN '2025-01-01 12:34:56+00' ELSE '2025-01-02 00:00:00+00'::timestamptz END`, OIDTimestamptz, "2025-01-01 12:34:56+00"},
		{"case_uuid_ok", `SELECT CASE WHEN true THEN '01234567-89ab-cdef-0123-456789abcdef' ELSE 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid END`, OIDUUID, "01234567-89ab-cdef-0123-456789abcdef"},
		{"case_json_ok", `SELECT CASE WHEN true THEN '{"x":1}' ELSE '{"y":2}'::json END`, OIDJSON, `{"x":1}`},
		{"case_jsonb_ok", `SELECT CASE WHEN true THEN '{"x":1}' ELSE jsonb_build_object('a', 1) END`, OIDJSONB, `{"x":1}`},
		{"coalesce_date_ok", `SELECT COALESCE(NULL::date, '2025-01-01')`, OIDDate, "2025-01-01"},
		{"coalesce_jsonb_ok", `SELECT COALESCE(NULL::jsonb, '{"k":1}')`, OIDJSONB, `{"k":1}`},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s cols = %+v, want OID %d", tc.name, gotCols, tc.wantOID)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		res := c.readUntilReady(t)
		if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != tc.want {
			t.Fatalf("%s text = (rows=%q, err=%v), want [[%q]]", tc.name, res.rows, res.err, tc.want)
		}
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"case_date_bad", `SELECT CASE WHEN true THEN 'bad' ELSE '2025-01-01'::date END`},
		{"case_ts_bad", `SELECT CASE WHEN true THEN 'bad' ELSE '2025-01-01 00:00:00'::timestamp END`},
		{"case_tstz_bad", `SELECT CASE WHEN true THEN 'bad' ELSE '2025-01-01 00:00:00+00'::timestamptz END`},
		{"case_uuid_bad", `SELECT CASE WHEN true THEN 'bad' ELSE '01234567-89ab-cdef-0123-456789abcdef'::uuid END`},
		{"case_json_bad", `SELECT CASE WHEN true THEN 'bad' ELSE '{"a":1}'::json END`},
		{"case_jsonb_bad", `SELECT CASE WHEN true THEN 'bad' ELSE jsonb_build_object('a', 1) END`},
		{"coalesce_date_bad", `SELECT COALESCE(NULL::date, 'bad')`},
		{"coalesce_jsonb_bad", `SELECT COALESCE(NULL::jsonb, 'bad')`},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if res := c.readUntilReady(t); res.err == nil || res.err.Code != SQLStateInvalidTextRepr {
			t.Fatalf("%s text = %+v, want SQLSTATE %s", tc.name, res, SQLStateInvalidTextRepr)
		}
	}
	// Direct numeric validation check (OID 1700).
	if got, err := appendEncodedTextCoerced(nil, []byte("12.34e-2"), 1700, true); err != nil || string(got) != "12.34e-2" {
		t.Fatalf("numeric valid = (%q, %v), want (12.34e-2, nil)", got, err)
	}
	if _, err := appendEncodedTextCoerced(nil, []byte("bad_num"), 1700, true); err == nil {
		t.Fatalf("expected 22P02 for invalid numeric text")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateInvalidTextRepr {
		t.Fatalf("invalid numeric err = %v, want PGError %s", err, SQLStateInvalidTextRepr)
	}

	// 13. String fallbacks for typed array results (PR #889 PRRT_kwDOWSOVKs7HNBmu).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
		want    string
	}{
		{"coalesce_arr_valid", `SELECT COALESCE('{1,2}', ARRAY[3])`, OIDInt8Array, "{1,2}"},
		{"coalesce_arr_null_elem", `SELECT COALESCE('{1,NULL}', ARRAY[3])`, OIDInt8Array, "{1,NULL}"},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s cols = %+v, want OID %d", tc.name, gotCols, tc.wantOID)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		res := c.readUntilReady(t)
		if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != tc.want {
			t.Fatalf("%s text = (rows=%q, err=%v), want [[%q]]", tc.name, res.rows, res.err, tc.want)
		}
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"case_arr_bad_str", `SELECT CASE WHEN true THEN 'bad' ELSE ARRAY[1] END`},
		{"coalesce_arr_bad_lit", `SELECT COALESCE('{bad}', ARRAY[1])`},
		{"coalesce_arr_quoted_null", `SELECT COALESCE('{"NULL"}', ARRAY[1])`},
		{"case_name_arr_bad_str", `SELECT CASE WHEN true THEN 'bad' ELSE ARRAY['a'::name, NULL] END`},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if res := c.readUntilReady(t); res.err == nil || res.err.Code != SQLStateInvalidTextRepr {
			t.Fatalf("%s text = %+v, want SQLSTATE %s", tc.name, res, SQLStateInvalidTextRepr)
		}
	}
	if got, err := appendEncodedQueryValueText(nil, query.StringValue("{1,2}"), OIDInt8Array); err != nil || string(got) != "{1,2}" {
		t.Fatalf("direct query.Value array literal valid = (%q, %v), want ({1,2}, nil)", got, err)
	}
	for _, bad := range []string{"{bad}", `{"NULL"}`} {
		if _, err := appendEncodedQueryValueText(nil, query.StringValue(bad), OIDInt8Array); err == nil {
			t.Fatalf("expected 22P02 for direct query.Value %q under OIDInt8Array", bad)
		} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateInvalidTextRepr {
			t.Fatalf("direct query.Value %q err = %v, want PGError %s", bad, err, SQLStateInvalidTextRepr)
		}
	}

	// 14. NAME[] NULL element preservation in text and binary formats (PR #889 PRRT_kwDOWSOVKs7HNBmz).
	_, gotCols = describeStmtOIDs(t, c, "tp_name_arr_null", `SELECT ARRAY['a'::name, NULL]`, nil)
	if len(gotCols) != 1 || gotCols[0].OID != OIDNameArray {
		t.Fatalf("name_arr_null cols = %+v, want OID %d", gotCols, OIDNameArray)
	}
	c.writeBind("", "tp_name_arr_null", nil, nil, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "{a,NULL}" {
		t.Fatalf("name_arr_null text = (rows=%q, err=%v), want {a,NULL}", res.rows, res.err)
	}
	c.writeBind("", "tp_name_arr_null", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	binRes := c.readUntilReady(t)
	if binRes.err != nil || len(binRes.rows) != 1 || len(binRes.rows[0]) != 1 {
		t.Fatalf("name_arr_null binary = (rows=%v, err=%v)", binRes.rows, binRes.err)
	}
	rawBin := binRes.rows[0][0]
	wantBin := []byte{
		0, 0, 0, 1, // ndim = 1
		0, 0, 0, 1, // has_null = 1
		0, 0, 0, 19, // elemOID = name (19)
		0, 0, 0, 2, // dim length = 2
		0, 0, 0, 1, // lower bound = 1
		0, 0, 0, 1, 'a', // elem 0 = "a"
		0xff, 0xff, 0xff, 0xff, // elem 1 = NULL
	}
	if !slices.Equal(rawBin, wantBin) {
		t.Fatalf("name_arr_null binary = %x, want %x", rawBin, wantBin)
	}
	// Empty string must stay distinct from NULL.
	_, gotCols = describeStmtOIDs(t, c, "tp_name_arr_empty", `SELECT ARRAY['a'::name, '']`, nil)
	if len(gotCols) != 1 || gotCols[0].OID != OIDNameArray {
		t.Fatalf("name_arr_empty cols = %+v, want OID %d", gotCols, OIDNameArray)
	}
	c.writeBind("", "tp_name_arr_empty", nil, nil, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != `{a,""}` {
		t.Fatalf("name_arr_empty text = (rows=%q, err=%v), want {a,\"\"}", res.rows, res.err)
	}
	c.writeBind("", "tp_name_arr_empty", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	binRes = c.readUntilReady(t)
	if binRes.err != nil || len(binRes.rows) != 1 {
		t.Fatalf("name_arr_empty binary = (rows=%v, err=%v)", binRes.rows, binRes.err)
	}
	wantEmptyBin := []byte{
		0, 0, 0, 1, // ndim = 1
		0, 0, 0, 0, // has_null = 0
		0, 0, 0, 19, // elemOID = name (19)
		0, 0, 0, 2, // dim length = 2
		0, 0, 0, 1, // lower bound = 1
		0, 0, 0, 1, 'a', // elem 0 = "a"
		0, 0, 0, 0, // elem 1 = ""
	}
	if !slices.Equal(binRes.rows[0][0], wantEmptyBin) {
		t.Fatalf("name_arr_empty binary = %x, want %x", binRes.rows[0][0], wantEmptyBin)
	}
	nameNullQV := query.ArrayValue([]query.Value{query.StringValue("a"), query.NullValue()})
	if got, err := appendEncodedQueryValueText(nil, nameNullQV, OIDNameArray); err != nil || string(got) != "{a,NULL}" {
		t.Fatalf("direct query.Value name[] text = (%q, %v), want ({a,NULL}, nil)", got, err)
	}
	if got, err := appendEncodedQueryValueBinary(nil, nameNullQV, OIDNameArray); err != nil || !slices.Equal(got, wantBin) {
		t.Fatalf("direct query.Value name[] binary = (%x, %v), want (%x, nil)", got, err, wantBin)
	}
	// Non-JSON string under OIDNameArray still fails closed in binary mode.
	if _, err := appendEncodedBinary(nil, "bad", OIDNameArray); err == nil {
		t.Fatalf("expected 0A000 for string fallback under OIDNameArray binary")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateFeatureNotSupported {
		t.Fatalf("OIDNameArray binary string err = %v, want PGError %s", err, SQLStateFeatureNotSupported)
	}

	// 15. FLOAT4 range validation, explicit infinity/NaN, and underflow (PR #889 PRRT_kwDOWSOVKs7HNBm1).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"float4_pos_overflow", `SELECT CASE WHEN true THEN '1e50' ELSE 1::float4 END`},
		{"float4_neg_overflow", `SELECT CASE WHEN true THEN '-1e50' ELSE 1::float4 END`},
		{"float4_underflow", `SELECT CASE WHEN true THEN '1e-50' ELSE 1::float4 END`},
	} {
		for _, fm := range []struct {
			label string
			code  int16
		}{
			{"text", FormatText},
			{"binary", FormatBinary},
		} {
			c.parseStmt(t, "tp_"+tc.name+"_"+fm.label, tc.sql, nil)
			c.writeBind("", "tp_"+tc.name+"_"+fm.label, nil, nil, []int16{fm.code})
			c.writeExecute("", 0)
			c.writeSync()
			if res := c.readUntilReady(t); res.err == nil || res.err.Code != "22003" {
				t.Fatalf("%s (%s) = %+v, want SQLSTATE 22003", tc.name, fm.label, res)
			}
		}
	}
	c.parseStmt(t, "tp_float4_arr_overflow", `SELECT ARRAY[1::float4, '1e50']`, nil)
	c.writeBind("", "tp_float4_arr_overflow", nil, nil, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err == nil || res.err.Code != "22003" {
		t.Fatalf("float4_arr_overflow = %+v, want SQLSTATE 22003", res)
	}
	for _, tc := range []struct {
		name     string
		sql      string
		wantText string
		wantBits uint32
		checkNaN bool
	}{
		{"float4_pos_inf", `SELECT CASE WHEN true THEN 'Infinity' ELSE 1::float4 END`, "+Inf", 0x7f800000, false},
		{"float4_neg_inf", `SELECT CASE WHEN true THEN '-Infinity' ELSE 1::float4 END`, "-Inf", 0xff800000, false},
		{"float4_nan", `SELECT CASE WHEN true THEN 'NaN' ELSE 1::float4 END`, "NaN", 0, true},
		{"float4_zero_exp", `SELECT CASE WHEN true THEN '0e-50' ELSE 1::float4 END`, "0", 0x00000000, false},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != OIDFloat4 {
			t.Fatalf("%s cols = %+v, want OID %d", tc.name, gotCols, OIDFloat4)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if res := c.readUntilReady(t); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != tc.wantText {
			t.Fatalf("%s text = (rows=%q, err=%v), want %q", tc.name, res.rows, res.err, tc.wantText)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		binRes := c.readUntilReady(t)
		if binRes.err != nil || len(binRes.rows) != 1 || len(binRes.rows[0][0]) != 4 {
			t.Fatalf("%s binary = (rows=%v, err=%v)", tc.name, binRes.rows, binRes.err)
		}
		gotBits := binary.BigEndian.Uint32(binRes.rows[0][0])
		if tc.checkNaN {
			if !math.IsNaN(float64(math.Float32frombits(gotBits))) {
				t.Fatalf("%s binary = 0x%08x, want NaN", tc.name, gotBits)
			}
		} else if gotBits != tc.wantBits {
			t.Fatalf("%s binary = 0x%08x, want 0x%08x", tc.name, gotBits, tc.wantBits)
		}
	}
	for _, fn := range []struct {
		name string
		call func() ([]byte, error)
	}{
		{"binary_float64_overflow", func() ([]byte, error) { return appendEncodedBinary(nil, float64(1e50), OIDFloat4) }},
		{"text_float64_overflow", func() ([]byte, error) { return appendEncodedText(nil, float64(1e50), OIDFloat4) }},
		{"qv_text_float64_overflow", func() ([]byte, error) { return appendEncodedQueryValueText(nil, query.Float64Value(1e50), OIDFloat4) }},
		{"qv_arr_float64_overflow", func() ([]byte, error) {
			return appendPGQueryValueArrayText(nil, []query.Value{query.Float64Value(1e50)}, OIDFloat4Array)
		}},
	} {
		if _, err := fn.call(); err == nil {
			t.Fatalf("expected 22003 for %s", fn.name)
		} else if pe, ok := err.(*PGError); !ok || pe.Code != "22003" {
			t.Fatalf("%s err = %v, want PGError 22003", fn.name, err)
		}
	}

	// 16. Shared FLOAT4/FLOAT8 text parsing between streaming and buffered Bind paths (PR #889 PRRT_kwDOWSOVKs7HNhtF / PRRT_kwDOWSOVKs7HNy7e).
	if pv, _, err := decodeParamValueText([]byte("16777217"), OIDFloat4, nil); err != nil || pv.Val.F64 != 16777216 {
		t.Fatalf("decodeParamValueText(16777217, float4) = (%v, %v), want 16777216", pv.Val.F64, err)
	}
	if _, _, err := decodeParamValueText([]byte("1e50"), OIDFloat4, nil); err == nil {
		t.Fatalf("expected 22003 from decodeParamValueText(1e50, float4)")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != "22003" {
		t.Fatalf("decodeParamValueText(1e50, float4) err = %v, want PGError 22003", err)
	}
	if r := c.simpleQuery(`CREATE TABLE tp_f4_stream (id INT PRIMARY KEY, v REAL)`); r.err != nil {
		t.Fatalf("CREATE TABLE tp_f4_stream: %+v", r.err)
	}
	if r := c.simpleQuery(`INSERT INTO tp_f4_stream VALUES (1, 1.0)`); r.err != nil {
		t.Fatalf("INSERT tp_f4_stream: %+v", r.err)
	}
	// Streaming path has FROM table (ps.streamSel != nil); buffered path is FROM-less.
	for _, mode := range []struct {
		name string
		sql  string
	}{
		{"streaming", `SELECT $1 FROM tp_f4_stream WHERE id = 1`},
		{"buffered", `SELECT $1`},
	} {
		stmtName := "tp_f4_param_" + mode.name
		c.parseStmt(t, stmtName, mode.sql, []uint32{OIDFloat4})
		c.writeBind("", stmtName, []int16{FormatText}, [][]byte{[]byte("16777217")}, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		r := c.readUntilReady(t)
		if r.err != nil || len(r.rows) != 1 || len(r.rows[0][0]) != 4 {
			t.Fatalf("f4 %s rounding = (rows=%v, err=%v)", mode.name, r.rows, r.err)
		}
		if gotBits, wantBits := binary.BigEndian.Uint32(r.rows[0][0]), math.Float32bits(16777216); gotBits != wantBits {
			t.Fatalf("f4 %s rounding bits = 0x%08x, want 0x%08x (16777216)", mode.name, gotBits, wantBits)
		}
		c.writeBind("", stmtName, []int16{FormatText}, [][]byte{[]byte("1e50")}, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		if r := c.readUntilReady(t); r.err == nil || r.err.Code != "22003" {
			t.Fatalf("f4 %s overflow = %+v, want SQLSTATE 22003", mode.name, r)
		}
	}

	// 17. decodeAnyArrayValue rejects JSON null and trailing garbage (PR #889 PRRT_kwDOWSOVKs7HNhtS).
	// Note: query.parsePGArrayLiteral (query/expr.go:4987) rejects any leading '[' with 0A000
	// ("explicit array bounds are unsupported") rather than 22P02.
	for _, tc := range []struct {
		name     string
		sql      string
		wantCode string
	}{
		{"coalesce_arr_json_null", `SELECT COALESCE('null', ARRAY[1])`, SQLStateInvalidTextRepr},
		{"coalesce_arr_trailing_garbage", `SELECT COALESCE('[1]garbage', ARRAY[1])`, SQLStateFeatureNotSupported},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if r := c.readUntilReady(t); r.err == nil || r.err.Code != tc.wantCode {
			t.Fatalf("%s = (err=%+v), want SQLSTATE %s", tc.name, r.err, tc.wantCode)
		}
	}
	if _, ok := decodeAnyArrayValue("null"); ok {
		t.Fatalf("decodeAnyArrayValue(\"null\") = true, want false")
	}
	if _, ok := decodeAnyArrayValue("[1]garbage"); ok {
		t.Fatalf("decodeAnyArrayValue(\"[1]garbage\") = true, want false")
	}
	if elems, ok := decodeAnyArrayValue("[1, 2]  "); !ok || len(elems) != 2 {
		t.Fatalf("decodeAnyArrayValue(\"[1, 2]  \") = (%v, %v), want len 2, true", elems, ok)
	}

	// 18. Canonical temporal text normalization matching binary encoding (PR #889 PRRT_kwDOWSOVKs7HNy7m).
	for _, tc := range []struct {
		name    string
		sql     string
		wantOID uint32
		want    string
	}{
		{"ts_strip_tz", `SELECT CASE WHEN true THEN '2025-01-01 12:00:00+02' ELSE '2025-01-01 00:00:00'::timestamp END`, OIDTimestamp, "2025-01-01 12:00:00"},
		{"date_to_ts", `SELECT CASE WHEN true THEN '2025-01-01' ELSE '2025-01-01 00:00:00'::timestamp END`, OIDTimestamp, "2025-01-01 00:00:00"},
		{"tstz_to_utc", `SELECT CASE WHEN true THEN '2025-01-01 12:00:00+02' ELSE '2025-01-01 00:00:00+00'::timestamptz END`, OIDTimestamptz, "2025-01-01 10:00:00+00"},
		{"date_to_tstz", `SELECT CASE WHEN true THEN '2025-01-01' ELSE '2025-01-01 00:00:00+00'::timestamptz END`, OIDTimestamptz, "2025-01-01 00:00:00+00"},
		{"ts_pos_inf", `SELECT CASE WHEN true THEN 'infinity' ELSE '2025-01-01 00:00:00'::timestamp END`, OIDTimestamp, "infinity"},
		{"tstz_neg_inf", `SELECT CASE WHEN true THEN '-infinity' ELSE '2025-01-01 00:00:00+00'::timestamptz END`, OIDTimestamptz, "-infinity"},
	} {
		_, gotCols = describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotCols) != 1 || gotCols[0].OID != tc.wantOID {
			t.Fatalf("%s cols = %+v, want OID %d", tc.name, gotCols, tc.wantOID)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		r := c.readUntilReady(t)
		if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != tc.want {
			t.Fatalf("%s text = (rows=%q, err=%v), want %q", tc.name, r.rows, r.err, tc.want)
		}
	}

	// 19. Multidimensional NAME[] binary fails closed with 0A000 (review 6448350817 cross-file finding).
	nestedNameQV := query.ArrayValue([]query.Value{
		query.ArrayValue([]query.Value{query.StringValue("public")}),
	})
	if _, err := appendEncodedQueryValueBinary(nil, nestedNameQV, OIDNameArray); err == nil {
		t.Fatalf("expected 0A000 for nested NAME[] query.Value binary encoding")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateFeatureNotSupported {
		t.Fatalf("nested NAME[] query.Value binary err = %v, want PGError %s", err, SQLStateFeatureNotSupported)
	}
	c.parseStmt(t, "tp_nested_name_arr_bin", `SELECT ARRAY[current_schemas(true)]`, nil)
	c.writeBind("", "tp_nested_name_arr_bin", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	if r := c.readUntilReady(t); r.err == nil || r.err.Code != SQLStateFeatureNotSupported {
		t.Fatalf("nested NAME[] binary = %+v, want SQLSTATE %s", r, SQLStateFeatureNotSupported)
	}

	// 20. Inferred array parameters remain usable in subscript expressions (PR #889 PRRT_kwDOWSOVKs7HOCwN).
	binI8Arr42 := []byte{
		0, 0, 0, 1, // ndim = 1
		0, 0, 0, 0, // has_null = 0
		0, 0, 0, 20, // elemOID = int8 (20)
		0, 0, 0, 1, // dim length = 1
		0, 0, 0, 1, // lower bound = 1
		0, 0, 0, 8, // elem 0 len = 8
		0, 0, 0, 0, 0, 0, 0, 42, // elem 0 = 42
	}
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"arr_sub_paren", `SELECT ($1)[1], COALESCE($1, ARRAY[1])`},
		{"arr_sub_bare", `SELECT $1[1], COALESCE($1, ARRAY[1])`},
	} {
		gotParams, gotCols := describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, nil)
		if len(gotParams) != 1 || gotParams[0] != OIDInt8Array {
			t.Fatalf("%s paramOIDs = %v, want [%d]", tc.name, gotParams, OIDInt8Array)
		}
		if len(gotCols) != 2 || gotCols[0].OID != OIDInt8 || gotCols[1].OID != OIDInt8Array {
			t.Fatalf("%s cols = %+v, want [int8, int8[]]", tc.name, gotCols)
		}
		// Binary int8[] {42}
		c.writeBind("", "tp_"+tc.name, []int16{FormatBinary}, [][]byte{binI8Arr42}, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		r := c.readUntilReady(t)
		if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "42" || string(r.rows[0][1]) != "{42}" {
			t.Fatalf("%s binary = (rows=%q, err=%v), want [42, {42}]", tc.name, r.rows, r.err)
		}
		// Text "{42}"
		c.writeBind("", "tp_"+tc.name, []int16{FormatText}, [][]byte{[]byte("{42}")}, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		r = c.readUntilReady(t)
		if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "42" || string(r.rows[0][1]) != "{42}" {
			t.Fatalf("%s text = (rows=%q, err=%v), want [42, {42}]", tc.name, r.rows, r.err)
		}
		// NULL
		c.writeBind("", "tp_"+tc.name, []int16{FormatText}, [][]byte{nil}, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		r = c.readUntilReady(t)
		if r.err != nil || len(r.rows) != 1 || r.rows[0][0] != nil || string(r.rows[0][1]) != "{1}" {
			t.Fatalf("%s null = (rows=%q, err=%v), want [nil, {1}]", tc.name, r.rows, r.err)
		}
	}
	// Explicit casts must not be double-wrapped.
	if got := annotateExplicitArrayParams(`SELECT $1::INT4[], CAST($1 AS INT4[]), $1[1]`, nil, map[int]string{0: "INT8[]"}); got != `SELECT $1::INT4[], CAST($1 AS INT4[]), ($1::INT8[])[1]` {
		t.Fatalf("annotateExplicitArrayParams = %q", got)
	}

	// 21. Strict BYTEA octal and escape validation matching query/expr.go (PR #889 PRRT_kwDOWSOVKs7HOCwT).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"bytea_octal_400", `SELECT CASE WHEN true THEN '\400' ELSE 'fallback'::bytea END`},
		{"bytea_bad_escape_q", `SELECT CASE WHEN true THEN '\q' ELSE 'fallback'::bytea END`},
		{"bytea_trunc_octal", `SELECT CASE WHEN true THEN '\12' ELSE 'fallback'::bytea END`},
	} {
		for _, fm := range []struct {
			label string
			code  int16
		}{
			{"text", FormatText},
			{"binary", FormatBinary},
		} {
			c.parseStmt(t, "tp_"+tc.name+"_"+fm.label, tc.sql, nil)
			c.writeBind("", "tp_"+tc.name+"_"+fm.label, nil, nil, []int16{fm.code})
			c.writeExecute("", 0)
			c.writeSync()
			if r := c.readUntilReady(t); r.err == nil || r.err.Code != SQLStateInvalidTextRepr {
				t.Fatalf("%s (%s) = (err=%+v), want SQLSTATE %s", tc.name, fm.label, r.err, SQLStateInvalidTextRepr)
			}
		}
	}
	for _, tc := range []struct {
		name     string
		sql      string
		wantText string
		wantBin  []byte
	}{
		{"bytea_octal_377", `SELECT CASE WHEN true THEN '\377' ELSE 'fallback'::bytea END`, `\xff`, []byte{0xff}},
		{"bytea_escaped_bs", `SELECT CASE WHEN true THEN '\\' ELSE 'fallback'::bytea END`, `\x5c`, []byte{'\\'}},
	} {
		c.parseStmt(t, "tp_"+tc.name, tc.sql, nil)
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatText})
		c.writeExecute("", 0)
		c.writeSync()
		if r := c.readUntilReady(t); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != tc.wantText {
			t.Fatalf("%s text = (rows=%q, err=%v), want %q", tc.name, r.rows, r.err, tc.wantText)
		}
		c.writeBind("", "tp_"+tc.name, nil, nil, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		if r := c.readUntilReady(t); r.err != nil || len(r.rows) != 1 || !slices.Equal(r.rows[0][0], tc.wantBin) {
			t.Fatalf("%s binary = (rows=%x, err=%v), want %x", tc.name, r.rows, r.err, tc.wantBin)
		}
	}
	for _, bad := range []string{`\400`, `\q`, `\12`} {
		if _, err := decodePGByteaText([]byte(bad)); err == nil {
			t.Fatalf("decodePGByteaText(%q) succeeded, want error", bad)
		}
		if _, _, err := decodePGByteaTextInto(nil, []byte(bad)); err == nil {
			t.Fatalf("decodePGByteaTextInto(%q) succeeded, want error", bad)
		}
	}

	// 22. Temporal, OID, and NUMERIC array OID mapping parity & subscript tests (PR #889 PRRT_kwDOWSOVKs7HOZv0).
	for _, oid := range []uint32{
		OIDBoolArray, OIDByteaArray, OIDNameArray, OIDInt2Array, OIDInt4Array,
		OIDTextArray, OIDBPCharArray, OIDVarcharArray, OIDDateArray,
		OIDTimestampArray, OIDTimestamptzArray, OIDInt8Array, OIDFloat4Array,
		OIDFloat8Array, OIDNumericArray, OIDArrayOID, OIDJSONArray, OIDJSONBArray,
		OIDUUIDArray,
	} {
		if !isPGArrayOID(oid) {
			t.Fatalf("expected isPGArrayOID(%d) == true", oid)
		}
		if pgArrayOIDToSQLType(oid) == "" {
			t.Fatalf("pgArrayOIDToSQLType(%d) is empty", oid)
		}
		if pgArrayOIDToExactSQLType(oid) == "" {
			t.Fatalf("pgArrayOIDToExactSQLType(%d) is empty", oid)
		}
	}
	var binDateArr [28]byte
	binary.BigEndian.PutUint32(binDateArr[0:4], 1)
	binary.BigEndian.PutUint32(binDateArr[8:12], OIDDate)
	binary.BigEndian.PutUint32(binDateArr[12:16], 1)
	binary.BigEndian.PutUint32(binDateArr[16:20], 1)
	binary.BigEndian.PutUint32(binDateArr[20:24], 4)
	binary.BigEndian.PutUint32(binDateArr[24:28], uint32(daysFromCivil(2025, 1, 2)-daysFromCivil(2000, 1, 1)))
	var binOIDArr [28]byte
	binary.BigEndian.PutUint32(binOIDArr[0:4], 1)
	binary.BigEndian.PutUint32(binOIDArr[8:12], OIDOID)
	binary.BigEndian.PutUint32(binOIDArr[12:16], 1)
	binary.BigEndian.PutUint32(binOIDArr[16:20], 1)
	binary.BigEndian.PutUint32(binOIDArr[20:24], 4)
	binary.BigEndian.PutUint32(binOIDArr[24:28], 12345)
	var binTSArr [32]byte
	binary.BigEndian.PutUint32(binTSArr[0:4], 1)
	binary.BigEndian.PutUint32(binTSArr[8:12], OIDTimestamp)
	binary.BigEndian.PutUint32(binTSArr[12:16], 1)
	binary.BigEndian.PutUint32(binTSArr[16:20], 1)
	binary.BigEndian.PutUint32(binTSArr[20:24], 8)
	if _, err := appendEncodedTimestampBinary(binTSArr[24:24], "2025-01-02 03:04:05", OIDTimestamp); err != nil {
		t.Fatalf("appendEncodedTimestampBinary(ts): %v", err)
	}
	var binTSTZArr [32]byte
	binary.BigEndian.PutUint32(binTSTZArr[0:4], 1)
	binary.BigEndian.PutUint32(binTSTZArr[8:12], OIDTimestamptz)
	binary.BigEndian.PutUint32(binTSTZArr[12:16], 1)
	binary.BigEndian.PutUint32(binTSTZArr[16:20], 1)
	binary.BigEndian.PutUint32(binTSTZArr[20:24], 8)
	if _, err := appendEncodedTimestampBinary(binTSTZArr[24:24], "2025-01-02 03:04:05+00", OIDTimestamptz); err != nil {
		t.Fatalf("appendEncodedTimestampBinary(tstz): %v", err)
	}
	for _, tc := range []struct {
		name      string
		sql       string
		clientOID []uint32
		wantParam uint32
		textVal   string
		binVal    []byte
		wantElem  string
		wantArr   string
	}{
		{"date_arr_inferred", `SELECT $1[1], COALESCE($1, ARRAY['2025-01-01'::date])`, nil, OIDDateArray, `{2025-01-02}`, binDateArr[:], "2025-01-02", "{2025-01-02}"},
		{"date_arr_client", `SELECT $1[1], $1`, []uint32{OIDDateArray}, OIDDateArray, `{2025-01-02}`, binDateArr[:], "2025-01-02", "{2025-01-02}"},
		{"ts_arr_inferred", `SELECT $1[1], COALESCE($1, ARRAY['2025-01-01 00:00:00'::timestamp])`, nil, OIDTimestampArray, `{"2025-01-02 03:04:05"}`, binTSArr[:], "2025-01-02 03:04:05", `{"2025-01-02 03:04:05"}`},
		{"tstz_arr_inferred", `SELECT $1[1], COALESCE($1, ARRAY['2025-01-01 00:00:00+00'::timestamptz])`, nil, OIDTimestamptzArray, `{"2025-01-02 03:04:05+00"}`, binTSTZArr[:], "2025-01-02 03:04:05+00", `{"2025-01-02 03:04:05+00"}`},
		{"oid_arr_inferred", `SELECT $1[1], COALESCE($1, ARRAY[1::oid])`, nil, OIDArrayOID, `{12345}`, binOIDArr[:], "12345", "{12345}"},
		{"oid_arr_client", `SELECT $1[1], $1`, []uint32{OIDArrayOID}, OIDArrayOID, `{12345}`, binOIDArr[:], "12345", "{12345}"},
	} {
		gotParams, gotCols := describeStmtOIDs(t, c, "tp_"+tc.name, tc.sql, tc.clientOID)
		if len(gotParams) != 1 || gotParams[0] != tc.wantParam {
			t.Fatalf("%s params = %v, want [%d]", tc.name, gotParams, tc.wantParam)
		}
		if len(gotCols) != 2 || gotCols[1].OID != tc.wantParam {
			t.Fatalf("%s cols = %+v, want col[1].OID=%d", tc.name, gotCols, tc.wantParam)
		}
		for _, bm := range []struct {
			label string
			fmt   int16
			val   []byte
		}{
			{"text", FormatText, []byte(tc.textVal)},
			{"binary", FormatBinary, tc.binVal},
		} {
			c.writeBind("", "tp_"+tc.name, []int16{bm.fmt}, [][]byte{bm.val}, []int16{FormatText})
			c.writeExecute("", 0)
			c.writeSync()
			r := c.readUntilReady(t)
			if r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != tc.wantElem || string(r.rows[0][1]) != tc.wantArr {
				t.Fatalf("%s (%s) = (rows=%q, err=%v), want [%q, %q]", tc.name, bm.label, r.rows, r.err, tc.wantElem, tc.wantArr)
			}
		}
	}

	// 23. FLOAT4 underflow rejected with 22003 on both streaming and buffered Bind paths (PR #889 PRRT_kwDOWSOVKs7HOZv-).
	if _, _, err := decodeParamValueText([]byte("1e-50"), OIDFloat4, nil); err == nil {
		t.Fatalf("expected 22003 from decodeParamValueText(1e-50, float4)")
	} else if pe, ok := err.(*PGError); !ok || pe.Code != "22003" {
		t.Fatalf("decodeParamValueText(1e-50, float4) err = %v, want PGError 22003", err)
	}
	for _, mode := range []struct {
		name string
		sql  string
	}{
		{"streaming", `SELECT $1, $1::real FROM tp_f4_stream WHERE id = 1`},
		{"buffered", `SELECT $1, $1::real`},
	} {
		stmtName := "tp_f4_uf_" + mode.name
		c.parseStmt(t, stmtName, mode.sql, []uint32{OIDFloat4})
		c.writeBind("", stmtName, []int16{FormatText}, [][]byte{[]byte("1e-50")}, []int16{FormatBinary})
		c.writeExecute("", 0)
		c.writeSync()
		if r := c.readUntilReady(t); r.err == nil || r.err.Code != "22003" {
			t.Fatalf("f4 %s underflow = (err=%+v), want SQLSTATE 22003", mode.name, r.err)
		}
	}

	// 24. Preserve known client-supplied scalar OIDs when projecting parameters (PR #889 PRRT_kwDOWSOVKs7HO7Nb).
	for _, tc := range []struct {
		name string
		oid  uint32
	}{
		{"param_varchar", OIDVarchar},
		{"param_name", OIDName},
		{"param_bpchar", 1042},
	} {
		gotParams, gotCols := describeStmtOIDs(t, c, "tp_"+tc.name, `SELECT $1`, []uint32{tc.oid})
		if len(gotParams) != 1 || gotParams[0] != tc.oid {
			t.Fatalf("%s params = %v, want [%d]", tc.name, gotParams, tc.oid)
		}
		if len(gotCols) != 1 || gotCols[0].OID != tc.oid {
			t.Fatalf("%s cols = %+v, want OID %d", tc.name, gotCols, tc.oid)
		}
	}

	// 25. NULLIF preserves the first argument's wire OID (PR #889 PRRT_kwDOWSOVKs7HO7Nk).
	_, gotCols = describeStmtOIDs(t, c, "tp_nullif_name_arr", `SELECT NULLIF(current_schemas(true), ARRAY['__absent_schema__'])`, nil)
	if len(gotCols) != 1 || gotCols[0].OID != OIDNameArray {
		t.Fatalf("nullif_name_arr cols = %+v, want OID %d", gotCols, OIDNameArray)
	}
	c.writeBind("", "tp_nullif_name_arr", nil, nil, []int16{FormatText})
	c.writeExecute("", 0)
	c.writeSync()
	if r := c.readUntilReady(t); r.err != nil || len(r.rows) != 1 || len(r.rows[0][0]) == 0 {
		t.Fatalf("nullif_name_arr text = (rows=%q, err=%v)", r.rows, r.err)
	}
	c.writeBind("", "tp_nullif_name_arr", nil, nil, []int16{FormatBinary})
	c.writeExecute("", 0)
	c.writeSync()
	if r := c.readUntilReady(t); r.err != nil || len(r.rows) != 1 || len(r.rows[0][0]) < 12 || binary.BigEndian.Uint32(r.rows[0][0][8:12]) != OIDName {
		t.Fatalf("nullif_name_arr binary = (rows=%x, err=%v), want elemOID=%d", r.rows, r.err, OIDName)
	}
}
