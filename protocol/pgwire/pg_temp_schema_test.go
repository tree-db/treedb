package pgwire

import (
	"bytes"
	"encoding/binary"
	"testing"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestPGTempSchemaOIDInferenceAndEncoding(t *testing.T) {
	if OIDOID != 26 {
		t.Fatalf("OIDOID = %d, want 26", OIDOID)
	}
	if got := oidTypeSize(OIDOID); got != 4 {
		t.Fatalf("oidTypeSize(OIDOID) = %d, want 4", got)
	}

	cases := []struct {
		name string
		expr *tdbsql.FuncExpr
		want uint32
	}{
		{name: "unqualified pg_my_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_my_temp_schema"}, want: OIDOID},
		{name: "qualified pg_my_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_catalog.pg_my_temp_schema"}, want: OIDOID},
		{name: "upper qualified PG_MY_TEMP_SCHEMA", expr: &tdbsql.FuncExpr{Name: "PG_CATALOG.PG_MY_TEMP_SCHEMA"}, want: OIDOID},
		{name: "unqualified pg_is_other_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_is_other_temp_schema"}, want: OIDBool},
		{name: "qualified pg_is_other_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_catalog.pg_is_other_temp_schema"}, want: OIDBool},
		{name: "upper qualified PG_IS_OTHER_TEMP_SCHEMA", expr: &tdbsql.FuncExpr{Name: "PG_CATALOG.PG_IS_OTHER_TEMP_SCHEMA"}, want: OIDBool},
	}
	for _, tc := range cases {
		if got := inferExprOID(tc.expr, nil); got != tc.want {
			t.Fatalf("%s: inferExprOID = %d, want %d", tc.name, got, tc.want)
		}
	}

	// Binary OID encoding must be exactly 4 bytes (big-endian uint32).
	for _, v := range []int64{0, 16384, 4294967295} {
		gotBin, err := appendEncodedBinary(nil, v, OIDOID)
		if err != nil {
			t.Fatalf("appendEncodedBinary(%d, OIDOID) err: %v", v, err)
		}
		wantBin := binary.BigEndian.AppendUint32(nil, uint32(v))
		if len(gotBin) != 4 || !bytes.Equal(gotBin, wantBin) {
			t.Fatalf("appendEncodedBinary(%d, OIDOID) = %x (len %d), want %x (len 4)", v, gotBin, len(gotBin), wantBin)
		}
	}

	// Unary negation must not preserve OIDOID (result is signed int8).
	negOID := &tdbsql.UnaryExpr{Op: query.OpNeg, Child: &tdbsql.FuncExpr{Name: "pg_my_temp_schema"}}
	if got := inferExprOID(negOID, nil); got != OIDInt8 {
		t.Fatalf("inferExprOID(-pg_my_temp_schema()) = %d, want OIDInt8(%d)", got, OIDInt8)
	}
	// SUM over OIDOID must widen to OIDText (matching overflow-safe integer SUM policy).
	sumOID := &tdbsql.FuncExpr{Name: "SUM", Args: []tdbsql.Expr{&tdbsql.ParamExpr{Index: 0}}}
	if got := inferExprOID(sumOID, &selectSchemaScope{paramOIDs: []uint32{OIDOID}}); got != OIDText {
		t.Fatalf("inferExprOID(SUM($1::oid)) = %d, want OIDText(%d)", got, OIDText)
	}
	absOID := &tdbsql.FuncExpr{Name: "ABS", Args: []tdbsql.Expr{&tdbsql.ParamExpr{Index: 0}}}
	if got := inferExprOID(absOID, &selectSchemaScope{paramOIDs: []uint32{OIDOID}}); got != OIDInt8 {
		t.Fatalf("inferExprOID(ABS($1::oid)) = %d, want OIDInt8(%d)", got, OIDInt8)
	}

	// Binary OID encoding must reject out-of-range ints (22003) and non-integer values (22P02).
	for _, bad := range []int64{-1, 4294967296} {
		_, err := appendEncodedBinary(nil, bad, OIDOID)
		pgErr, ok := err.(*PGError)
		if !ok || pgErr.Code != "22003" {
			t.Fatalf("appendEncodedBinary(%d, OIDOID) err = %v, want PGError 22003", bad, err)
		}
	}
	if _, err := appendEncodedBinary(nil, float64(1.5), OIDOID); err == nil {
		t.Fatalf("appendEncodedBinary(1.5, OIDOID): expected error")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != SQLStateInvalidTextRepr {
		t.Fatalf("appendEncodedBinary(1.5, OIDOID) err = %v, want PGError %s", err, SQLStateInvalidTextRepr)
	}

	gotText, err := appendEncodedText(nil, int64(0), OIDOID)
	if err != nil {
		t.Fatalf("appendEncodedText(0, OIDOID) err: %v", err)
	}
	if string(gotText) != "0" {
		t.Fatalf("appendEncodedText(0, OIDOID) = %q, want %q", gotText, "0")
	}

	// Binary OID decoding must accept unsigned 32-bit values (including > math.MaxInt32)
	// in both decodeParamBinary and decodeParamValueBinary, and reject non-4-byte payloads.
	const highOID uint32 = 3000000000
	var highOIDBuf [4]byte
	binary.BigEndian.PutUint32(highOIDBuf[:], highOID)

	if got, err := decodeParamBinary(highOIDBuf[:], OIDOID); err != nil || got != int64(highOID) {
		t.Fatalf("decodeParamBinary(3000000000, OIDOID) = (%v, %v), want (%d, nil)", got, err, highOID)
	}
	if _, err := decodeParamBinary([]byte{0, 1}, OIDOID); err == nil {
		t.Fatalf("decodeParamBinary(short, OIDOID): expected error")
	}
	if pv, _, err := decodeParamValueBinary(highOIDBuf[:], OIDOID, nil); err != nil || pv.Val.I64 != int64(highOID) {
		t.Fatalf("decodeParamValueBinary(3000000000, OIDOID) = (%+v, %v), want (%d, nil)", pv.Val, err, highOID)
	}
	if _, _, err := decodeParamValueBinary([]byte{0, 1}, OIDOID, nil); err == nil {
		t.Fatalf("decodeParamValueBinary(short, OIDOID): expected error")
	}
}

func TestPGTempSchemaBinaryOIDBind(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	c.parseStmt(t, "s_other_temp", `SELECT pg_is_other_temp_schema($1)`, []uint32{OIDOID})
	for _, oid := range []uint32{0, 16384, 3000000000, 4294967295} {
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], oid)
		r := c.execExtended(t, "s_other_temp", []int16{FormatBinary}, [][]byte{buf[:]}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("pg_is_other_temp_schema(bin oid=%d) err: %v", oid, r.err)
		}
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{0}) {
			t.Fatalf("pg_is_other_temp_schema(bin oid=%d) rows=%v, want [[0]]", oid, r.rows)
		}
	}
}

func TestPGTempSchemaTextOIDInputBinaryOutput(t *testing.T) {
	// Text OID decoding must match SQL evalPGIsOtherTempSchema semantics in both
	// decodeParamText and decodeParamValueText (including +sign, uint32 range, and SQLSTATE).
	if got, err := decodeParamText([]byte("3000000000"), OIDOID); err != nil || got != int64(3000000000) {
		t.Fatalf("decodeParamText(3000000000, OIDOID) = (%v, %v), want (3000000000, nil)", got, err)
	}
	if got, err := decodeParamText([]byte("+2200"), OIDOID); err != nil || got != int64(2200) {
		t.Fatalf("decodeParamText(+2200, OIDOID) = (%v, %v), want (2200, nil)", got, err)
	}
	if got, err := decodeParamText([]byte("4294967295"), OIDOID); err != nil || got != int64(4294967295) {
		t.Fatalf("decodeParamText(4294967295, OIDOID) = (%v, %v), want (4294967295, nil)", got, err)
	}
	for _, tc := range []struct {
		in   string
		code string
	}{
		{in: "4294967296", code: "22003"},
		{in: "-1", code: "22003"},
		{in: "not_an_oid", code: SQLStateInvalidTextRepr},
	} {
		if _, err := decodeParamText([]byte(tc.in), OIDOID); err == nil {
			t.Fatalf("decodeParamText(%q, OIDOID): expected %s error", tc.in, tc.code)
		} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != tc.code {
			t.Fatalf("decodeParamText(%q, OIDOID) err = %v, want PGError %s", tc.in, err, tc.code)
		}
		if _, _, err := decodeParamValueText([]byte(tc.in), OIDOID, nil); err == nil {
			t.Fatalf("decodeParamValueText(%q, OIDOID): expected %s error", tc.in, tc.code)
		} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != tc.code {
			t.Fatalf("decodeParamValueText(%q, OIDOID) err = %v, want PGError %s", tc.in, err, tc.code)
		}
	}
	if pv, _, err := decodeParamValueText([]byte("+2200"), OIDOID, nil); err != nil || pv.Val.I64 != int64(2200) {
		t.Fatalf("decodeParamValueText(+2200, OIDOID) = (%+v, %v), want (2200, nil)", pv.Val, err)
	}
	if pv, _, err := decodeParamValueText([]byte("3000000000"), OIDOID, nil); err != nil || pv.Val.I64 != int64(3000000000) {
		t.Fatalf("decodeParamValueText(3000000000, OIDOID) = (%+v, %v), want (3000000000, nil)", pv.Val, err)
	}

	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	c.parseStmt(t, "s_oid_echo", `SELECT $1`, []uint32{OIDOID})
	for _, tc := range []struct {
		text string
		want uint32
	}{
		{text: "16384", want: 16384},
		{text: "3000000000", want: 3000000000},
		{text: "4294967295", want: 4294967295},
	} {
		r := c.execExtended(t, "s_oid_echo", []int16{FormatText}, [][]byte{[]byte(tc.text)}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("SELECT $1 (text oid=%s, binary out) err: %v", tc.text, r.err)
		}
		wantBin := binary.BigEndian.AppendUint32(nil, tc.want)
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || len(r.rows[0][0]) != 4 || !bytes.Equal(r.rows[0][0], wantBin) {
			t.Fatalf("SELECT $1 (text oid=%s, binary out) rows=%x, want %x (len 4)", tc.text, r.rows, wantBin)
		}
	}
}

func TestPGTempSchemaDescribeInferredParamOID(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`SELECT pg_is_other_temp_schema($1)`,
		`SELECT pg_catalog.pg_is_other_temp_schema($1)`,
		`SELECT pg_is_other_temp_schema($1::oid)`,
	} {
		c.parseStmt(t, "s_inf_oid", q, nil)
		descPayload := append(append([]byte{'S'}, "s_inf_oid"...), 0)
		if err := c.writeMsg(msgDescribe, descPayload); err != nil {
			t.Fatalf("write Describe: %v", err)
		}
		if err := c.writeMsg(msgSync, nil); err != nil {
			t.Fatalf("write Sync: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		var gotParamOIDs []uint32
		for {
			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("readMsg: %v", err)
			}
			switch typ {
			case respParamDescription:
				n := int(binary.BigEndian.Uint16(payload[:2]))
				gotParamOIDs = make([]uint32, n)
				for i := 0; i < n; i++ {
					gotParamOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i : 6+4*i])
				}
			case respReadyForQuery:
				goto done
			case respError:
				t.Fatalf("Describe(%q) error: %v", q, parseErrorPayload(payload))
			}
		}
	done:
		if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDOID {
			t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", q, gotParamOIDs, OIDOID)
		}
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], 3000000000)
		r := c.execExtended(t, "s_inf_oid", []int16{FormatBinary}, [][]byte{buf[:]}, []int16{FormatBinary}, 0)
		if r.err != nil || len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{0}) {
			t.Fatalf("execExtended(%q, bin 3000000000) = (rows=%v, err=%v), want ([[0]], nil)", q, r.rows, r.err)
		}
	}
}

func TestPGTempSchemaSumOIDWidensToInt8(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE t_sum_oid (id BIGINT PRIMARY KEY) ENGINE=row`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}
	if r := c.simpleQuery(`INSERT INTO t_sum_oid (id) VALUES (1), (2)`); r.err != nil {
		t.Fatalf("INSERT: %v", r.err)
	}

	const q = `SELECT SUM($1) FROM t_sum_oid WHERE NOT pg_is_other_temp_schema($1)`
	c.parseStmt(t, "s_sum_oid", q, nil)
	descPayload := append(append([]byte{'S'}, "s_sum_oid"...), 0)
	if err := c.writeMsg(msgDescribe, descPayload); err != nil {
		t.Fatalf("write Describe: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var gotCols []colDesc
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respRowDescription:
			gotCols = parseRowDescription(payload)
		case respReadyForQuery:
			goto described
		case respError:
			t.Fatalf("Describe(%q) error: %v", q, parseErrorPayload(payload))
		}
	}
described:
	if len(gotCols) != 1 || gotCols[0].OID != OIDText {
		t.Fatalf("Describe(%q) cols = %+v, want OIDText(%d)", q, gotCols, OIDText)
	}

	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], 3000000000)
	r := c.execExtended(t, "s_sum_oid", []int16{FormatBinary}, [][]byte{buf[:]}, []int16{FormatBinary}, 0)
	if r.err != nil {
		t.Fatalf("execExtended(%q, 3000000000) err: %v", q, r.err)
	}
	wantText := []byte("6000000000")
	if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], wantText) {
		t.Fatalf("execExtended(%q, 3000000000) rows = %q, want %q", q, r.rows, wantText)
	}
}

func TestPGTempSchemaNegatedParamOIDWidensToInt8(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	const q = `SELECT -pg_my_temp_schema() > $1`
	c.parseStmt(t, "s_neg_oid", q, nil)
	descPayload := append(append([]byte{'S'}, "s_neg_oid"...), 0)
	if err := c.writeMsg(msgDescribe, descPayload); err != nil {
		t.Fatalf("write Describe: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var gotParamOIDs []uint32
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respParamDescription:
			n := int(binary.BigEndian.Uint16(payload[:2]))
			gotParamOIDs = make([]uint32, n)
			for i := 0; i < n; i++ {
				gotParamOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i : 6+4*i])
			}
		case respReadyForQuery:
			goto described
		case respError:
			t.Fatalf("Describe(%q) error: %v", q, parseErrorPayload(payload))
		}
	}
described:
	if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDInt8 {
		t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", q, gotParamOIDs, OIDInt8)
	}

	r := c.execExtended(t, "s_neg_oid", []int16{FormatText}, [][]byte{[]byte("-1")}, []int16{FormatBinary}, 0)
	if r.err != nil || len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{1}) {
		t.Fatalf("execExtended(%q, '-1') = (rows=%v, err=%v), want ([[1]], nil)", q, r.rows, r.err)
	}
}

func TestPGTempSchemaABSParamOIDWidensToInt8(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	const q = `SELECT ABS(pg_my_temp_schema()) > $1`
	c.parseStmt(t, "s_abs_oid", q, nil)
	descPayload := append(append([]byte{'S'}, "s_abs_oid"...), 0)
	if err := c.writeMsg(msgDescribe, descPayload); err != nil {
		t.Fatalf("write Describe: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var gotParamOIDs []uint32
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respParamDescription:
			n := int(binary.BigEndian.Uint16(payload[:2]))
			gotParamOIDs = make([]uint32, n)
			for i := 0; i < n; i++ {
				gotParamOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i : 6+4*i])
			}
		case respReadyForQuery:
			goto described
		case respError:
			t.Fatalf("Describe(%q) error: %v", q, parseErrorPayload(payload))
		}
	}
described:
	if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDInt8 {
		t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", q, gotParamOIDs, OIDInt8)
	}

	r := c.execExtended(t, "s_abs_oid", []int16{FormatText}, [][]byte{[]byte("-1")}, []int16{FormatBinary}, 0)
	if r.err != nil || len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{1}) {
		t.Fatalf("execExtended(%q, '-1') = (rows=%v, err=%v), want ([[1]], nil)", q, r.rows, r.err)
	}
}

func TestPGTempSchemaCastOIDResultDescription(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	cases := []struct {
		name     string
		sql      string
		params   [][]byte
		paramFmt []int16
		wantBin  []byte
	}{
		{
			name:     "param_cast_oid",
			sql:      `SELECT $1::oid`,
			params:   [][]byte{binary.BigEndian.AppendUint32(nil, 3000000000)},
			paramFmt: []int16{FormatBinary},
			wantBin:  binary.BigEndian.AppendUint32(nil, 3000000000),
		},
		{
			name:     "func_cast_oid",
			sql:      `SELECT pg_my_temp_schema()::oid`,
			params:   nil,
			paramFmt: nil,
			wantBin:  binary.BigEndian.AppendUint32(nil, 0),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c.parseStmt(t, tc.name, tc.sql, nil)
			descPayload := append(append([]byte{'S'}, tc.name...), 0)
			if err := c.writeMsg(msgDescribe, descPayload); err != nil {
				t.Fatalf("write Describe: %v", err)
			}
			if err := c.writeMsg(msgSync, nil); err != nil {
				t.Fatalf("write Sync: %v", err)
			}
			if err := c.w.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
			var gotCols []colDesc
			for {
				typ, payload, err := c.readMsg()
				if err != nil {
					t.Fatalf("readMsg: %v", err)
				}
				switch typ {
				case respRowDescription:
					gotCols = parseRowDescription(payload)
				case respReadyForQuery:
					goto described
				case respError:
					t.Fatalf("Describe(%q) error: %v", tc.sql, parseErrorPayload(payload))
				}
			}
		described:
			if len(gotCols) != 1 || gotCols[0].OID != OIDOID {
				t.Fatalf("Describe(%q) cols = %+v, want OIDOID(%d)", tc.sql, gotCols, OIDOID)
			}
			r := c.execExtended(t, tc.name, tc.paramFmt, tc.params, []int16{FormatBinary}, 0)
			if r.err != nil {
				t.Fatalf("execExtended(%q) err: %v", tc.sql, r.err)
			}
			if len(r.rows) != 1 || len(r.rows[0]) != 1 || len(r.rows[0][0]) != 4 || !bytes.Equal(r.rows[0][0], tc.wantBin) {
				t.Fatalf("execExtended(%q) rows = %x, want %x (len 4)", tc.sql, r.rows, tc.wantBin)
			}
		})
	}
}

func TestPGTempSchemaBinaryOIDFallback(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	cases := []struct {
		name     string
		sql      string
		wantOID  uint32
		paramVal []byte
		wantText string
	}{
		{
			name:     "div_fractional_float8",
			sql:      `SELECT 10::oid / $1`,
			wantOID:  OIDFloat8,
			paramVal: []byte("0.5"),
			wantText: "20",
		},
		{
			name:     "bitand_int8",
			sql:      `SELECT 10::oid & $1`,
			wantOID:  OIDInt8,
			paramVal: []byte("6"),
			wantText: "2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c.parseStmt(t, tc.name, tc.sql, nil)
			descPayload := append(append([]byte{'S'}, tc.name...), 0)
			if err := c.writeMsg(msgDescribe, descPayload); err != nil {
				t.Fatalf("write Describe: %v", err)
			}
			if err := c.writeMsg(msgSync, nil); err != nil {
				t.Fatalf("write Sync: %v", err)
			}
			if err := c.w.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
			var gotParamOIDs []uint32
			for {
				typ, payload, err := c.readMsg()
				if err != nil {
					t.Fatalf("readMsg: %v", err)
				}
				switch typ {
				case respParamDescription:
					n := int(binary.BigEndian.Uint16(payload[:2]))
					gotParamOIDs = make([]uint32, n)
					for i := 0; i < n; i++ {
						gotParamOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i : 6+4*i])
					}
				case respReadyForQuery:
					goto described
				case respError:
					t.Fatalf("Describe(%q) error: %v", tc.sql, parseErrorPayload(payload))
				}
			}
		described:
			if len(gotParamOIDs) != 1 || gotParamOIDs[0] != tc.wantOID {
				t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", tc.sql, gotParamOIDs, tc.wantOID)
			}
			r := c.execExtended(t, tc.name, []int16{FormatText}, [][]byte{tc.paramVal}, []int16{FormatText}, 0)
			if r.err != nil {
				t.Fatalf("execExtended(%q, %q) err: %v", tc.sql, tc.paramVal, r.err)
			}
			if len(r.rows) != 1 || len(r.rows[0]) != 1 || string(r.rows[0][0]) != tc.wantText {
				t.Fatalf("execExtended(%q, %q) rows = %q, want [[%q]]", tc.sql, tc.paramVal, r.rows, tc.wantText)
			}
		})
	}
}
