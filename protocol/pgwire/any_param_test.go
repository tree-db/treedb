package pgwire

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"
)

func encodeBinaryInt8Array(vals []int64) []byte {
	if len(vals) == 0 {
		buf := make([]byte, 12)
		binary.BigEndian.PutUint32(buf[8:12], OIDInt8)
		return buf
	}
	buf := make([]byte, 12+8+len(vals)*12)
	binary.BigEndian.PutUint32(buf[0:4], 1) // ndim
	binary.BigEndian.PutUint32(buf[4:8], 0) // hasNull
	binary.BigEndian.PutUint32(buf[8:12], OIDInt8)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(vals)))
	binary.BigEndian.PutUint32(buf[16:20], 1) // lowerBound
	off := 20
	for _, v := range vals {
		binary.BigEndian.PutUint32(buf[off:off+4], 8)
		binary.BigEndian.PutUint64(buf[off+4:off+12], uint64(v))
		off += 12
	}
	return buf
}

func encodeBinaryInt4Array(vals []int32) []byte {
	if len(vals) == 0 {
		buf := make([]byte, 12)
		binary.BigEndian.PutUint32(buf[8:12], OIDInt4)
		return buf
	}
	buf := make([]byte, 12+8+len(vals)*8)
	binary.BigEndian.PutUint32(buf[0:4], 1)
	binary.BigEndian.PutUint32(buf[4:8], 0)
	binary.BigEndian.PutUint32(buf[8:12], OIDInt4)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(vals)))
	binary.BigEndian.PutUint32(buf[16:20], 1)
	off := 20
	for _, v := range vals {
		binary.BigEndian.PutUint32(buf[off:off+4], 4)
		binary.BigEndian.PutUint32(buf[off+4:off+8], uint32(v))
		off += 8
	}
	return buf
}

func encodeBinaryTextArray(vals []string) []byte {
	if len(vals) == 0 {
		buf := make([]byte, 12)
		binary.BigEndian.PutUint32(buf[8:12], OIDText)
		return buf
	}
	total := 12 + 8
	for _, s := range vals {
		total += 4 + len(s)
	}
	buf := make([]byte, total)
	binary.BigEndian.PutUint32(buf[0:4], 1)
	binary.BigEndian.PutUint32(buf[4:8], 0)
	binary.BigEndian.PutUint32(buf[8:12], OIDText)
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

func describeParamOIDs(t *testing.T, c *pgClient, name, query string) []uint32 {
	t.Helper()
	c.writeParse(name, query, nil)
	c.writeDescribe('S', name)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) < 2 {
		t.Fatalf("Describe(%s) param description = %q %v %v", name, typ, payload, err)
	}
	n := int(binary.BigEndian.Uint16(payload[0:2]))
	if len(payload) != 2+4*n {
		t.Fatalf("Describe(%s) param payload len = %d, want %d", name, len(payload), 2+4*n)
	}
	oids := make([]uint32, n)
	for i := range oids {
		oids[i] = binary.BigEndian.Uint32(payload[2+4*i:])
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)
	return oids
}

func execBoundRows(t *testing.T, c *pgClient, stmtName string, paramFmts []int16, paramVals [][]byte) [][]string {
	t.Helper()
	c.writeBind("", stmtName, paramFmts, paramVals, nil)
	c.writeExecute("", 0)
	c.writeSync()
	res := c.readUntilReady(t)
	if res.err != nil {
		t.Fatalf("Bind+Execute(%s) failed: %+v", stmtName, res.err)
	}
	out := make([][]string, len(res.rows))
	for i, r := range res.rows {
		row := make([]string, len(r))
		for j, cell := range r {
			row[j] = string(cell)
		}
		out[i] = row
	}
	return out
}

func TestPGWire_UntypedAnyParamArrayOIDInference(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`CREATE TABLE notes (id BIGINT PRIMARY KEY, notebook_id BIGINT NOT NULL, title TEXT NOT NULL, done BOOLEAN NOT NULL, pinned BOOLEAN NOT NULL)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (1, 1, 'alpha note', false, true)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (2, 2, 'beta, note', true, false)`,
		`INSERT INTO notes (id, notebook_id, title, done, pinned) VALUES (3, 3, 'gamma note', false, false)`,
		`CREATE TABLE notes_i4 (id INT PRIMARY KEY, grp INT NOT NULL, label TEXT NOT NULL)`,
		`INSERT INTO notes_i4 (id, grp, label) VALUES (10, 100, 'x'), (20, 200, 'y')`,
	} {
		if res := c.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %+v", q, res.err)
		}
	}

	// 1. BIGINT column: notebook_id = ANY($1)
	const qBigInt = `SELECT id, notebook_id, title, done, pinned FROM notes WHERE notebook_id = ANY($1) ORDER BY id`
	gotOIDs := describeParamOIDs(t, c, "notes_any_i8", qBigInt)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("BIGINT ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}

	// Binary binds (matches pgx/v5 default for typed OIDInt8Array)
	rows := execBoundRows(t, c, "notes_any_i8", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1})})
	if len(rows) != 1 || rows[0][0] != "1" || rows[0][2] != "alpha note" {
		t.Fatalf("binary []int64{1} rows = %v, want id=1", rows)
	}
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1, 2})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
		t.Fatalf("binary []int64{1,2} rows = %v, want ids=1,2", rows)
	}
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array(nil)})
	if len(rows) != 0 {
		t.Fatalf("binary []int64{} rows = %v, want empty", rows)
	}

	// Text binds
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatText}, [][]byte{[]byte("{1}")})
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("text {1} rows = %v, want id=1", rows)
	}
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatText}, [][]byte{[]byte("{1,2}")})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
		t.Fatalf("text {1,2} rows = %v, want ids=1,2", rows)
	}
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatText}, [][]byte{[]byte("{}")})
	if len(rows) != 0 {
		t.Fatalf("text {} rows = %v, want empty", rows)
	}

	// 2. INT column: grp = ANY($1) (TreeDB stores INT columns as RowColInt64 / OIDInt8,
	// so inferred array OID is OIDInt8Array while binary bind respects header elemOID).
	const qInt4 = `SELECT id, label FROM notes_i4 WHERE grp = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "notes_any_i4", qInt4)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("INT ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "notes_any_i4", []int16{FormatBinary}, [][]byte{encodeBinaryInt4Array([]int32{200})})
	if len(rows) != 1 || rows[0][0] != "20" {
		t.Fatalf("binary []int32{200} rows = %v, want id=20", rows)
	}

	// 3. TEXT column: title = ANY($1)
	const qText = `SELECT id, title FROM notes WHERE title = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "notes_any_text", qText)
	if !slices.Equal(gotOIDs, []uint32{OIDTextArray}) {
		t.Fatalf("TEXT ANY param OIDs = %v, want [%d]", gotOIDs, OIDTextArray)
	}
	rows = execBoundRows(t, c, "notes_any_text", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"alpha note", "beta, note"})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "2" {
		t.Fatalf("binary text[] rows = %v, want ids=1,2", rows)
	}
	rows = execBoundRows(t, c, "notes_any_text", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray(nil)})
	if len(rows) != 0 {
		t.Fatalf("binary empty text[] rows = %v, want empty", rows)
	}

	// 4. Arithmetic LHS: (notebook_id + 1) = ANY($1) with binary and text binds.
	const qExprAdd = `SELECT id FROM notes WHERE (notebook_id + 1) = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "notes_any_add", qExprAdd)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("(notebook_id + 1) ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "notes_any_add", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{2, 4})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("binary (notebook_id + 1) = ANY({2,4}) rows = %v, want ids=1,3", rows)
	}
	rows = execBoundRows(t, c, "notes_any_add", []int16{FormatText}, [][]byte{[]byte("{3}")})
	if len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("text (notebook_id + 1) = ANY({3}) rows = %v, want id=2", rows)
	}

	// 5. 2D binary array bind: {{1,2},{3,4}} with notebook_id = ANY($1).
	buf2D := make([]byte, 12+16+4*(4+8))
	binary.BigEndian.PutUint32(buf2D[0:4], 2) // ndim
	binary.BigEndian.PutUint32(buf2D[4:8], 0)
	binary.BigEndian.PutUint32(buf2D[8:12], OIDInt8)
	binary.BigEndian.PutUint32(buf2D[12:16], 2) // dim0
	binary.BigEndian.PutUint32(buf2D[16:20], 1)
	binary.BigEndian.PutUint32(buf2D[20:24], 2) // dim1
	binary.BigEndian.PutUint32(buf2D[24:28], 1)
	off2D := 28
	for _, v := range []int64{1, 3, 9, 10} {
		binary.BigEndian.PutUint32(buf2D[off2D:off2D+4], 8)
		binary.BigEndian.PutUint64(buf2D[off2D+4:off2D+12], uint64(v))
		off2D += 12
	}
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatBinary}, [][]byte{buf2D})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("2D binary {{1,3},{9,10}} rows = %v, want ids=1,3", rows)
	}
	rows = execBoundRows(t, c, "notes_any_i8", []int16{FormatText}, [][]byte{[]byte("{{1,3},{9,10}}")})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("2D text {{1,3},{9,10}} rows = %v, want ids=1,3", rows)
	}

	// 6. CastExpr with type modifier: CAST(title AS VARCHAR(3)) = ANY($1) reports OIDTextArray.
	const qCastMod = `SELECT id FROM notes WHERE CAST(title AS VARCHAR(3)) = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "notes_any_cast_mod", qCastMod)
	if !slices.Equal(gotOIDs, []uint32{OIDTextArray}) {
		t.Fatalf("CAST(title AS VARCHAR(3)) ANY param OIDs = %v, want [%d]", gotOIDs, OIDTextArray)
	}
	rows = execBoundRows(t, c, "notes_any_cast_mod", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"alp"})})
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("binary CAST(title AS VARCHAR(3)) = ANY({'alp'}) rows = %v, want id=1", rows)
	}
	rows = execBoundRows(t, c, "notes_any_cast_mod", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"abc"})})
	if len(rows) != 0 {
		t.Fatalf("binary CAST(title AS VARCHAR(3)) = ANY({'abc'}) rows = %v, want empty", rows)
	}

	// 7. UUID cast and CHAR_LENGTH ParameterDescription OIDs (PR #836 round-3 finding 2).
	const qUUID = `SELECT id FROM notes WHERE CAST('01234567-89ab-cdef-0123-456789abcdef' AS UUID) = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "notes_any_uuid", qUUID)
	if !slices.Equal(gotOIDs, []uint32{OIDUUIDArray}) {
		t.Fatalf("UUID cast ANY param OIDs = %v, want [%d]", gotOIDs, OIDUUIDArray)
	}
	const qCharLen = `SELECT id FROM notes WHERE CHAR_LENGTH(title) = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "notes_any_charlen", qCharLen)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("CHAR_LENGTH ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}

	// 8. Explicit FLOAT8[] client OID against integer LHS returns false, not 22P02 (PR #836 round-3 finding 3).
	c.writeParse("explicit_f8_any", `SELECT 1 = ANY($1)`, []uint32{OIDFloat8Array})
	c.writeDescribe('S', "explicit_f8_any")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 6 || binary.BigEndian.Uint32(payload[2:6]) != OIDFloat8Array {
		t.Fatalf("explicit FLOAT8[] Describe = %q %v %v", typ, payload, err)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	bufF8 := make([]byte, 12+8+4+8)
	binary.BigEndian.PutUint32(bufF8[0:4], 1)
	binary.BigEndian.PutUint32(bufF8[8:12], OIDFloat8)
	binary.BigEndian.PutUint32(bufF8[12:16], 1)
	binary.BigEndian.PutUint32(bufF8[16:20], 1)
	binary.BigEndian.PutUint32(bufF8[20:24], 8)
	binary.BigEndian.PutUint64(bufF8[24:32], 0x3ff6666666666666) // 1.4
	rows = execBoundRows(t, c, "explicit_f8_any", []int16{FormatBinary}, [][]byte{bufF8})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("binary explicit FLOAT8[] {1.4} = %v, want [[f]]", rows)
	}
	rows = execBoundRows(t, c, "explicit_f8_any", []int16{FormatText}, [][]byte{[]byte("{1.4}")})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("text explicit FLOAT8[] {1.4} = %v, want [[f]]", rows)
	}

	// 9. Explicit FLOAT8[] with redundant parens and inline comment inside ANY(...) (PR #836 round-4 finding 3).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"explicit_f8_parens", `SELECT 1 = ANY(($1))`},
		{"explicit_f8_comment", `SELECT 1 = ANY(/*c*/ $1)`},
	} {
		c.writeParse(tc.name, tc.sql, []uint32{OIDFloat8Array})
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respReadyForQuery)
		rows = execBoundRows(t, c, tc.name, []int16{FormatBinary}, [][]byte{bufF8})
		if len(rows) != 1 || rows[0][0] != "f" {
			t.Fatalf("%s binary {1.4} = %v, want [[f]]", tc.name, rows)
		}
		rows = execBoundRows(t, c, tc.name, []int16{FormatText}, [][]byte{[]byte("{1.4}")})
		if len(rows) != 1 || rows[0][0] != "f" {
			t.Fatalf("%s text {1.4} = %v, want [[f]]", tc.name, rows)
		}
	}

	// 10. Dollar-quoted strings containing ANY($1) are preserved verbatim (PR #836 round-5 finding 2).
	for _, tc := range []struct {
		name string
		sql  string
		want string
	}{
		{"dollar_untagged", `SELECT $$ANY($1)$$, 1 = ANY($1)`, "ANY($1)"},
		{"dollar_tagged", `SELECT $tag$ANY($1)$tag$, 1 = ANY($1)`, "ANY($1)"},
	} {
		c.writeParse(tc.name, tc.sql, []uint32{OIDFloat8Array})
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respReadyForQuery)
		rows = execBoundRows(t, c, tc.name, []int16{FormatText}, [][]byte{[]byte("{1.4}")})
		if len(rows) != 1 || rows[0][0] != tc.want || rows[0][1] != "f" {
			t.Fatalf("%s = %v, want [[%s f]]", tc.name, rows, tc.want)
		}
	}

	// 11. Explicit INT2[] overflow on streaming SELECT (PR #836 round-5 finding 1).
	c.writeParse("explicit_i2_stream", `SELECT id FROM notes WHERE id = ANY($1)`, []uint32{OIDInt2Array})
	c.writeBind("", "explicit_i2_stream", []int16{FormatText}, [][]byte{[]byte("{40000}")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	resOverflow := c.readUntilReady(t)
	if resOverflow.err == nil {
		t.Fatalf("expected INT2[] overflow error for {40000} on streaming SELECT, got rows=%v", resOverflow.rows)
	}

	// 12. Scalar UUID comparison advertises OIDUUID now that native UUID column support
	// and binary codecs are present (PR #838), and JSONB cast in ANY($1) infers OIDJSONBArray
	// (PR #836 round-5 finding 5).
	gotOIDs = describeParamOIDs(t, c, "uuid_scalar_eq", `SELECT CAST('01234567-89ab-cdef-0123-456789abcdef' AS UUID) = $1`)
	if !slices.Equal(gotOIDs, []uint32{OIDUUID}) {
		t.Fatalf("scalar UUID = $1 param OIDs = %v, want [%d]", gotOIDs, OIDUUID)
	}
	gotOIDs = describeParamOIDs(t, c, "jsonb_any", `SELECT id FROM notes WHERE CAST('1' AS JSONB) = ANY($1)`)
	if !slices.Equal(gotOIDs, []uint32{OIDJSONBArray}) {
		t.Fatalf("JSONB cast ANY param OIDs = %v, want [%d]", gotOIDs, OIDJSONBArray)
	}

	// 13. Reconciled OID when same $1 appears in multiple quantified comparisons (PR #836 round-6 finding 1).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"reconcile_int_then_float", `SELECT 1 = ANY($1), 1.4 = ANY($1)`},
		{"reconcile_float_then_int", `SELECT 1.4 = ANY($1), 1 = ANY($1)`},
	} {
		gotOIDs = describeParamOIDs(t, c, tc.name, tc.sql)
		if !slices.Equal(gotOIDs, []uint32{OIDFloat8Array}) {
			t.Fatalf("%s param OIDs = %v, want [%d]", tc.name, gotOIDs, OIDFloat8Array)
		}
		rows = execBoundRows(t, c, tc.name, []int16{FormatBinary}, [][]byte{bufF8})
		if len(rows) != 1 {
			t.Fatalf("%s binary {1.4} rows = %v, want 1 row", tc.name, rows)
		}
		if tc.name == "reconcile_int_then_float" && (rows[0][0] != "f" || rows[0][1] != "t") {
			t.Fatalf("%s binary {1.4} = %v, want [[f t]]", tc.name, rows)
		}
		if tc.name == "reconcile_float_then_int" && (rows[0][0] != "t" || rows[0][1] != "f") {
			t.Fatalf("%s binary {1.4} = %v, want [[t f]]", tc.name, rows)
		}
	}

	// 14. E'...' backslash escapes preserved in annotateExplicitQuantifiedArrayParams (PR #836 round-6 finding 3).
	c.writeParse("escape_str_any", `SELECT E'it\'s ANY($1)', 1 = ANY($1)`, []uint32{OIDFloat8Array})
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respReadyForQuery)
	rows = execBoundRows(t, c, "escape_str_any", []int16{FormatText}, [][]byte{[]byte("{1.4}")})
	if len(rows) != 1 || rows[0][0] != "it's ANY($1)" || rows[0][1] != "f" {
		t.Fatalf("escape_str_any = %v, want [[it's ANY($1) f]]", rows)
	}

	// 15. Quantified ANY($n) inside IN subquery and UNION ALL second branch (PR #836 round-7 finding 1).
	const qInSubq = `SELECT id FROM notes WHERE id IN (SELECT id FROM notes WHERE id = ANY($1)) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "in_subq_any", qInSubq)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("IN subquery ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "in_subq_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1, 3})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("binary IN subquery ANY({1,3}) = %v, want ids=1,3", rows)
	}

	const qUnionAll = `SELECT id FROM notes WHERE id = ANY($1) UNION ALL SELECT id FROM notes WHERE title = ANY($2)`
	gotOIDs = describeParamOIDs(t, c, "union_all_any", qUnionAll)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array, OIDTextArray}) {
		t.Fatalf("UNION ALL ANY param OIDs = %v, want [%d %d]", gotOIDs, OIDInt8Array, OIDTextArray)
	}
	rows = execBoundRows(t, c, "union_all_any", []int16{FormatBinary, FormatBinary}, [][]byte{
		encodeBinaryInt8Array([]int64{1}),
		encodeBinaryTextArray([]string{"gamma note"}),
	})
	if len(rows) != 2 {
		t.Fatalf("binary UNION ALL ANY = %v, want 2 rows", rows)
	}

	// 16. Repeated SUM(id) = ANY($1) infers OIDInt8Array and matches (PR #836 round-8 finding 1).
	const qSumRepeated = `SELECT SUM(id) = ANY($1), SUM(id) = ANY($1) FROM notes`
	gotOIDs = describeParamOIDs(t, c, "sum_repeated_any", qSumRepeated)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("repeated SUM(id) ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "sum_repeated_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{6})})
	if len(rows) != 1 || rows[0][0] != "t" || rows[0][1] != "t" {
		t.Fatalf("binary repeated SUM(id) = ANY({6}) = %v, want [[t t]]", rows)
	}

	// 17. CONCAT(title, title) = ANY($1) infers OIDTextArray (PR #836 round-8 finding 4).
	const qConcatAny = `SELECT id FROM notes WHERE CONCAT(title, title) = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "concat_any", qConcatAny)
	if !slices.Equal(gotOIDs, []uint32{OIDTextArray}) {
		t.Fatalf("CONCAT ANY param OIDs = %v, want [%d]", gotOIDs, OIDTextArray)
	}
	rows = execBoundRows(t, c, "concat_any", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"alpha notealpha note"})})
	if len(rows) != 1 || rows[0][0] != "1" {
		t.Fatalf("binary CONCAT ANY = %v, want [[1]]", rows)
	}

	// 18. CTE column scope inference (PR #836 round-9 finding 3).
	const qCTEAny = `WITH n AS (SELECT id FROM notes) SELECT id FROM n WHERE id = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "cte_any", qCTEAny)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("CTE ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "cte_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1, 3})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("binary CTE ANY = %v, want ids=1,3", rows)
	}

	// 19. ASCII(title) = ANY($1) infers OIDInt8Array (PR #836 round-9 finding 5).
	const qASCIIAny = `SELECT id FROM notes WHERE ASCII(title) = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "ascii_any", qASCIIAny)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("ASCII ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "ascii_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{98})}) // 'b'
	if len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("binary ASCII ANY = %v, want [[2]]", rows)
	}

	// 20. JOIN ... ON ... AND b.id = ANY($1) (PR #836 round-10 fix).
	const qJoinOnAny = `SELECT a.id FROM notes a JOIN notes b ON a.id = b.id AND b.id = ANY($1) ORDER BY a.id`
	gotOIDs = describeParamOIDs(t, c, "join_on_any", qJoinOnAny)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("JOIN ON ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "join_on_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1, 3})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("binary JOIN ON ANY = %v, want ids=1,3", rows)
	}

	// 21. Backtick-quoted identifiers containing ANY($1) are preserved verbatim (PR #836 codex P2).
	const qBacktick = "SELECT 1 AS `ANY($1)`, 1 = ANY($1)"
	annotated := annotateExplicitQuantifiedArrayParams(qBacktick, map[int]string{0: "FLOAT8[]"})
	if want := "SELECT 1 AS `ANY($1)`, 1 = ANY($1::FLOAT8[])"; annotated != want {
		t.Fatalf("annotateExplicitQuantifiedArrayParams backtick = %q, want %q", annotated, want)
	}
	c.writeParse("backtick_any", qBacktick, []uint32{OIDFloat8Array})
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respReadyForQuery)
	rows = execBoundRows(t, c, "backtick_any", []int16{FormatText}, [][]byte{[]byte("{1.4}")})
	if len(rows) != 1 || rows[0][0] != "1" || rows[0][1] != "f" {
		t.Fatalf("backtick_any = %v, want [[1 f]]", rows)
	}

	// 22. CTE column alias list: WITH n(x) AS (SELECT id FROM notes) SELECT x FROM n WHERE x = ANY($1).
	const qCTEAlias = `WITH n(x) AS (SELECT id FROM notes) SELECT x FROM n WHERE x = ANY($1) ORDER BY x`
	gotOIDs = describeParamOIDs(t, c, "cte_alias_any", qCTEAlias)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("CTE alias ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "cte_alias_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1, 3})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("binary CTE alias ANY = %v, want ids=1,3", rows)
	}

	// 23. Enclosing CTE visible inside derived subquery (PR #836 codex P2).
	const qEnclosingCTE = `WITH n AS (SELECT id FROM notes) SELECT id FROM (SELECT id FROM n WHERE id = ANY($1)) AS q ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "enclosing_cte_any", qEnclosingCTE)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("enclosing CTE subquery ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "enclosing_cte_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{2, 3})})
	if len(rows) != 2 || rows[0][0] != "2" || rows[1][0] != "3" {
		t.Fatalf("binary enclosing CTE subquery ANY = %v, want ids=2,3", rows)
	}

	// 24. Wrapped ANY($1) LHS expressions via shared tdbsql.InferExprType (#839).
	encodeBinaryFloat8Array := func(vals []float64) []byte {
		if len(vals) == 0 {
			buf := make([]byte, 12)
			binary.BigEndian.PutUint32(buf[8:12], OIDFloat8)
			return buf
		}
		buf := make([]byte, 12+8+len(vals)*12)
		binary.BigEndian.PutUint32(buf[0:4], 1)
		binary.BigEndian.PutUint32(buf[4:8], 0)
		binary.BigEndian.PutUint32(buf[8:12], OIDFloat8)
		binary.BigEndian.PutUint32(buf[12:16], uint32(len(vals)))
		binary.BigEndian.PutUint32(buf[16:20], 1)
		off := 20
		for _, v := range vals {
			binary.BigEndian.PutUint32(buf[off:off+4], 8)
			binary.BigEndian.PutUint64(buf[off+4:off+12], uint64(math.Float64bits(v)))
			off += 12
		}
		return buf
	}

	// 24a. COALESCE(1+0, 0) = ANY($1) -> OIDInt8Array in param mode (overflow flag ignored).
	const qCoalesceAddAny = `SELECT COALESCE(1+0, 0) = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "coalesce_add_any", qCoalesceAddAny)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("COALESCE(1+0, 0) ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "coalesce_add_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{1, 2})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary COALESCE(1+0, 0) = ANY({1,2}) = %v, want [[t]]", rows)
	}

	// 24b. MOD(1.5, 1) = ANY($1) -> OIDFloat8Array with binary float8[] bind.
	const qModFloatAny = `SELECT MOD(1.5, 1) = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "mod_float_any", qModFloatAny)
	if !slices.Equal(gotOIDs, []uint32{OIDFloat8Array}) {
		t.Fatalf("MOD(1.5, 1) ANY param OIDs = %v, want [%d]", gotOIDs, OIDFloat8Array)
	}
	rows = execBoundRows(t, c, "mod_float_any", []int16{FormatBinary}, [][]byte{encodeBinaryFloat8Array([]float64{0.5})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary MOD(1.5, 1) = ANY({0.5}) = %v, want [[t]]", rows)
	}
	rows = execBoundRows(t, c, "mod_float_any", []int16{FormatBinary}, [][]byte{encodeBinaryFloat8Array([]float64{0.25})})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("binary MOD(1.5, 1) = ANY({0.25}) = %v, want [[f]]", rows)
	}

	// 24c. LPAD / RPAD = ANY($1) -> OIDTextArray with binary text[] bind.
	const qLPadAny = `SELECT id FROM notes WHERE LPAD(title, 4, '0') = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "lpad_any", qLPadAny)
	if !slices.Equal(gotOIDs, []uint32{OIDTextArray}) {
		t.Fatalf("LPAD ANY param OIDs = %v, want [%d]", gotOIDs, OIDTextArray)
	}
	rows = execBoundRows(t, c, "lpad_any", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"alph", "gamm"})})
	if len(rows) != 2 || rows[0][0] != "1" || rows[1][0] != "3" {
		t.Fatalf("binary LPAD ANY = %v, want ids=1,3", rows)
	}
	const qRPadAny = `SELECT RPAD('hi', 4, '0') = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "rpad_any", qRPadAny)
	if !slices.Equal(gotOIDs, []uint32{OIDTextArray}) {
		t.Fatalf("RPAD ANY param OIDs = %v, want [%d]", gotOIDs, OIDTextArray)
	}
	rows = execBoundRows(t, c, "rpad_any", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"hi00"})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary RPAD ANY = %v, want [[t]]", rows)
	}

	// 24d. WIDTH_BUCKET(...) = ANY($1) -> OIDInt8Array with binary int8[] bind.
	const qWidthBucketAny = `SELECT id FROM notes WHERE WIDTH_BUCKET(notebook_id, 1, 4, 3) = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "width_bucket_any", qWidthBucketAny)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
		t.Fatalf("WIDTH_BUCKET ANY param OIDs = %v, want [%d]", gotOIDs, OIDInt8Array)
	}
	rows = execBoundRows(t, c, "width_bucket_any", []int16{FormatBinary}, [][]byte{encodeBinaryInt8Array([]int64{2})})
	if len(rows) != 1 || rows[0][0] != "2" {
		t.Fatalf("binary WIDTH_BUCKET ANY = %v, want [[2]]", rows)
	}

	// 24e. DOUBLE PRECISION cast alias = ANY($1) -> OIDFloat8Array with binary float8[] bind.
	const qDoublePrecAny = `SELECT id FROM notes WHERE CAST(notebook_id AS DOUBLE PRECISION) = ANY($1) ORDER BY id`
	gotOIDs = describeParamOIDs(t, c, "double_prec_any", qDoublePrecAny)
	if !slices.Equal(gotOIDs, []uint32{OIDFloat8Array}) {
		t.Fatalf("DOUBLE PRECISION cast ANY param OIDs = %v, want [%d]", gotOIDs, OIDFloat8Array)
	}
	rows = execBoundRows(t, c, "double_prec_any", []int16{FormatBinary}, [][]byte{encodeBinaryFloat8Array([]float64{2.0, 3.0})})
	if len(rows) != 2 || rows[0][0] != "2" || rows[1][0] != "3" {
		t.Fatalf("binary DOUBLE PRECISION cast ANY = %v, want ids=2,3", rows)
	}

	// 24f. Repeated $1 param reconciled across COALESCE(1+0, 0) and float literal.
	const qRepeatedWrapped = `SELECT COALESCE(1+0, 0) = ANY($1), 1.5 = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "repeated_wrapped_any", qRepeatedWrapped)
	if !slices.Equal(gotOIDs, []uint32{OIDFloat8Array}) {
		t.Fatalf("repeated wrapped ANY param OIDs = %v, want [%d]", gotOIDs, OIDFloat8Array)
	}
	rows = execBoundRows(t, c, "repeated_wrapped_any", []int16{FormatBinary}, [][]byte{encodeBinaryFloat8Array([]float64{1.5})})
	if len(rows) != 1 || rows[0][0] != "f" || rows[0][1] != "t" {
		t.Fatalf("binary repeated wrapped ANY = %v, want [[f t]]", rows)
	}

	// 25. Untyped string literal LHS in ANY($1) infers OIDTextArray (PR #889 PRRT_kwDOWSOVKs7HLHY2).
	const qStrLitAny = `SELECT 'abc' = ANY($1)`
	gotOIDs = describeParamOIDs(t, c, "str_lit_any", qStrLitAny)
	if !slices.Equal(gotOIDs, []uint32{OIDTextArray}) {
		t.Fatalf("string literal ANY param OIDs = %v, want [%d]", gotOIDs, OIDTextArray)
	}
	rows = execBoundRows(t, c, "str_lit_any", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"abc", "def"})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary 'abc' = ANY({'abc','def'}) = %v, want [[t]]", rows)
	}
	rows = execBoundRows(t, c, "str_lit_any", []int16{FormatBinary}, [][]byte{encodeBinaryTextArray([]string{"xyz"})})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("binary 'abc' = ANY({'xyz'}) = %v, want [[f]]", rows)
	}

	// 26. Arithmetic with untyped operand on LHS of ANY($2) / = $2 (PR #889 PRRT_kwDOWSOVKs7HLHY8).
	const qUntypedIntAddAny = `SELECT ($1 + 1) = ANY($2)`
	gotOIDs = describeParamOIDs(t, c, "untyped_int_add_any", qUntypedIntAddAny)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8, OIDInt8Array}) {
		t.Fatalf("($1 + 1) = ANY($2) param OIDs = %v, want [%d %d]", gotOIDs, OIDInt8, OIDInt8Array)
	}
	var binInt4 [8]byte
	binary.BigEndian.PutUint64(binInt4[:], uint64(4))
	rows = execBoundRows(t, c, "untyped_int_add_any", []int16{FormatBinary, FormatBinary}, [][]byte{binInt4[:], encodeBinaryInt8Array([]int64{5})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary (4 + 1) = ANY({5}) = %v, want [[t]]", rows)
	}
	rows = execBoundRows(t, c, "untyped_int_add_any", []int16{FormatBinary, FormatBinary}, [][]byte{binInt4[:], encodeBinaryInt8Array([]int64{6})})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("binary (4 + 1) = ANY({6}) = %v, want [[f]]", rows)
	}

	const qUntypedFloatAddAny = `SELECT ($1 + 1.5) = ANY($2)`
	gotOIDs = describeParamOIDs(t, c, "untyped_float_add_any", qUntypedFloatAddAny)
	if !slices.Equal(gotOIDs, []uint32{OIDFloat8, OIDFloat8Array}) {
		t.Fatalf("($1 + 1.5) = ANY($2) param OIDs = %v, want [%d %d]", gotOIDs, OIDFloat8, OIDFloat8Array)
	}
	var binFloat2 [8]byte
	binary.BigEndian.PutUint64(binFloat2[:], math.Float64bits(2.0))
	rows = execBoundRows(t, c, "untyped_float_add_any", []int16{FormatBinary, FormatBinary}, [][]byte{binFloat2[:], encodeBinaryFloat8Array([]float64{3.5})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary (2.0 + 1.5) = ANY({3.5}) = %v, want [[t]]", rows)
	}
	rows = execBoundRows(t, c, "untyped_float_add_any", []int16{FormatBinary, FormatBinary}, [][]byte{binFloat2[:], encodeBinaryFloat8Array([]float64{4.0})})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("binary (2.0 + 1.5) = ANY({4.0}) = %v, want [[f]]", rows)
	}

	const qUntypedAddEq = `SELECT (1 + $1) = $2`
	gotOIDs = describeParamOIDs(t, c, "untyped_add_eq", qUntypedAddEq)
	if !slices.Equal(gotOIDs, []uint32{OIDInt8, OIDInt8}) {
		t.Fatalf("(1 + $1) = $2 param OIDs = %v, want [%d %d]", gotOIDs, OIDInt8, OIDInt8)
	}

	// 27. Client-supplied FLOAT8 OID on ($1 + 1) = ANY($2) propagates to OIDFloat8Array (PR #889 PRRT_kwDOWSOVKs7HLYCs).
	c.writeParse("client_f8_add_any", `SELECT ($1 + 1) = ANY($2)`, []uint32{OIDFloat8, 0})
	c.writeDescribe('S', "client_f8_add_any")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 10 {
		t.Fatalf("client_f8_add_any Describe param desc = %q %v %v", typ, payload, err)
	}
	clientF8OIDs := []uint32{binary.BigEndian.Uint32(payload[2:6]), binary.BigEndian.Uint32(payload[6:10])}
	if !slices.Equal(clientF8OIDs, []uint32{OIDFloat8, OIDFloat8Array}) {
		t.Fatalf("client_f8_add_any param OIDs = %v, want [%d %d]", clientF8OIDs, OIDFloat8, OIDFloat8Array)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)
	var binFloat25 [8]byte
	binary.BigEndian.PutUint64(binFloat25[:], math.Float64bits(2.5))
	rows = execBoundRows(t, c, "client_f8_add_any", []int16{FormatBinary, FormatBinary}, [][]byte{binFloat25[:], encodeBinaryFloat8Array([]float64{3.5})})
	if len(rows) != 1 || rows[0][0] != "t" {
		t.Fatalf("binary client_f8_add_any (2.5 + 1) = ANY({3.5}) = %v, want [[t]]", rows)
	}
	rows = execBoundRows(t, c, "client_f8_add_any", []int16{FormatBinary, FormatBinary}, [][]byte{binFloat25[:], encodeBinaryFloat8Array([]float64{3.0})})
	if len(rows) != 1 || rows[0][0] != "f" {
		t.Fatalf("binary client_f8_add_any (2.5 + 1) = ANY({3.0}) = %v, want [[f]]", rows)
	}

	// 28. INT / INTEGER casts widen to OIDInt8Array for quantified ANY($1), while explicit INT4 stays strict (PR #889 PRRT_kwDOWSOVKs7HMuFt).
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"cast_int_any", `SELECT CAST(2 AS INT) = ANY($1)`},
		{"cast_integer_any", `SELECT CAST(2 AS INTEGER) = ANY($1)`},
	} {
		gotOIDs = describeParamOIDs(t, c, tc.name, tc.sql)
		if !slices.Equal(gotOIDs, []uint32{OIDInt8Array}) {
			t.Fatalf("%s (%s) param OIDs = %v, want [%d]", tc.name, tc.sql, gotOIDs, OIDInt8Array)
		}
		rows = execBoundRows(t, c, tc.name, []int16{FormatText}, [][]byte{[]byte("{4294967296,2}")})
		if len(rows) != 1 || rows[0][0] != "t" {
			t.Fatalf("%s text {4294967296,2} = %v, want [[t]]", tc.name, rows)
		}
	}
	gotOIDs = describeParamOIDs(t, c, "cast_int4_any", `SELECT CAST(2 AS INT4) = ANY($1)`)
	if !slices.Equal(gotOIDs, []uint32{OIDInt4Array}) {
		t.Fatalf("cast_int4_any param OIDs = %v, want [%d]", gotOIDs, OIDInt4Array)
	}
	c.writeBind("", "cast_int4_any", []int16{FormatText}, [][]byte{[]byte("{4294967296,2}")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	if res := c.readUntilReady(t); res.err == nil || res.err.Code != "22003" {
		t.Fatalf("cast_int4_any text {4294967296,2} = %+v, want SQLSTATE 22003", res)
	}
}

func TestDecodePGArrayBinaryToText_TypesAndErrors(t *testing.T) {
	if got := scalarOIDToArrayOID(OIDUUID); got != OIDUUIDArray {
		t.Fatalf("scalarOIDToArrayOID(OIDUUID) = %d, want %d", got, OIDUUIDArray)
	}
	// 1-element UUID array
	uuidBytes := []byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}
	buf := make([]byte, 12+8+4+16)
	binary.BigEndian.PutUint32(buf[0:4], 1)
	binary.BigEndian.PutUint32(buf[8:12], OIDUUID)
	binary.BigEndian.PutUint32(buf[12:16], 1)
	binary.BigEndian.PutUint32(buf[16:20], 1)
	binary.BigEndian.PutUint32(buf[20:24], 16)
	copy(buf[24:], uuidBytes)
	txt, err := decodePGArrayBinaryToText(buf, OIDUUIDArray)
	if err != nil {
		t.Fatalf("decode uuid array: %v", err)
	}
	if want := "{01234567-89ab-cdef-0123-456789abcdef}"; string(txt) != want {
		t.Fatalf("uuid array text = %q, want %q", txt, want)
	}

	// NULL element in int8 array
	nullBuf := make([]byte, 12+8+4+8+4)
	binary.BigEndian.PutUint32(nullBuf[0:4], 1)
	binary.BigEndian.PutUint32(nullBuf[4:8], 1)
	binary.BigEndian.PutUint32(nullBuf[8:12], OIDInt8)
	binary.BigEndian.PutUint32(nullBuf[12:16], 2)
	binary.BigEndian.PutUint32(nullBuf[16:20], 1)
	binary.BigEndian.PutUint32(nullBuf[20:24], 8)
	binary.BigEndian.PutUint64(nullBuf[24:32], 42)
	binary.BigEndian.PutUint32(nullBuf[32:36], 0xffffffff)
	txt, err = decodePGArrayBinaryToText(nullBuf, OIDInt8Array)
	if err != nil {
		t.Fatalf("decode nullable int8 array: %v", err)
	}
	if string(txt) != "{42,NULL}" {
		t.Fatalf("nullable int8 array text = %q, want {42,NULL}", txt)
	}

	// Truncated header
	if _, err := decodePGArrayBinaryToText([]byte{0, 0, 0}, OIDInt8Array); err == nil {
		t.Fatalf("expected error on truncated header")
	}

	// Unsupported binary element OID (e.g. numeric=1700) fails closed with 0A000 (PR #836 codex P2).
	numBuf := make([]byte, 12+8+4+8)
	binary.BigEndian.PutUint32(numBuf[0:4], 1)
	binary.BigEndian.PutUint32(numBuf[8:12], 1700) // OID numeric
	binary.BigEndian.PutUint32(numBuf[12:16], 1)
	binary.BigEndian.PutUint32(numBuf[16:20], 1)
	binary.BigEndian.PutUint32(numBuf[20:24], 8)
	if _, err := decodePGArrayBinaryToText(numBuf, OIDNumericArray); err == nil {
		t.Fatalf("expected error on unsupported binary numeric array element")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != SQLStateFeatureNotSupported {
		t.Fatalf("numeric binary array error = %v, want SQLSTATE %s", err, SQLStateFeatureNotSupported)
	}
}
