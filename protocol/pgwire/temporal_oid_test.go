package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

type rawColDesc struct {
	Name   string
	OID    uint32
	TypLen int16
	Format int16
}

func parseRawRowDescription(payload []byte) []rawColDesc {
	n := int(binary.BigEndian.Uint16(payload[:2]))
	off := 2
	cols := make([]rawColDesc, n)
	for i := 0; i < n; i++ {
		name, next, _ := readCString(payload, off)
		off = next
		// tableOID(4) + attNum(2) + typeOID(4) + typeSize(2) + typeMod(4) + format(2) = 18
		oid := binary.BigEndian.Uint32(payload[off+6 : off+10])
		typLen := int16(binary.BigEndian.Uint16(payload[off+10 : off+12]))
		fmtCode := int16(binary.BigEndian.Uint16(payload[off+16 : off+18]))
		off += 18
		cols[i] = rawColDesc{Name: name, OID: oid, TypLen: typLen, Format: fmtCode}
	}
	return cols
}

func (c *pgClient) simpleQueryRawCols(sqlStr string) (cols []rawColDesc, rows [][][]byte, err *PGError) {
	body := append([]byte(sqlStr), 0)
	_ = c.writeMsg(msgQuery, body)
	_ = c.w.Flush()
	for {
		typ, payload, rerr := c.readMsg()
		if rerr != nil {
			return nil, nil, &PGError{Code: SQLStateInternalError, Message: rerr.Error()}
		}
		switch typ {
		case respRowDescription:
			cols = parseRawRowDescription(payload)
		case respDataRow:
			rows = append(rows, parseDataRow(payload))
		case respError:
			err = parseErrorPayload(payload)
		case respReadyForQuery:
			c.state = payload[0]
			return cols, rows, err
		}
	}
}

func parsePGXCompatibleTimestamp(s string, withTZ bool) (time.Time, bool) {
	var layouts []string
	if withTZ {
		layouts = []string{
			"2006-01-02 15:04:05.999999999Z07:00:00",
			"2006-01-02 15:04:05.999999999Z07:00",
			"2006-01-02 15:04:05.999999999Z07",
			"2006-01-02 15:04:05Z07:00:00",
			"2006-01-02 15:04:05Z07:00",
			"2006-01-02 15:04:05Z07",
			"2006-01-02 15:04:05.999999999-07:00:00",
			"2006-01-02 15:04:05.999999999-07:00",
			"2006-01-02 15:04:05.999999999-07",
			"2006-01-02 15:04:05-07:00:00",
			"2006-01-02 15:04:05-07:00",
			"2006-01-02 15:04:05-07",
		}
	} else {
		layouts = []string{
			"2006-01-02 15:04:05.999999999",
			"2006-01-02 15:04:05",
		}
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func assertPGErrorCode(t *testing.T, err error, wantCode string, ctx string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: got nil error, want SQLSTATE %s", ctx, wantCode)
	}
	var pgErr *PGError
	if !errors.As(err, &pgErr) || pgErr.Code != wantCode {
		t.Fatalf("%s: got err=%v, want SQLSTATE %s", ctx, err, wantCode)
	}
}

func pgMicros(t time.Time) int64 {
	t = t.UTC().Round(time.Microsecond)
	return (t.Unix()-pgEpochUnixSec)*1_000_000 + int64(t.Nanosecond()/1000)
}

func TestPGWire_TemporalColumnOIDsAndCodecs(t *testing.T) {
	// 1. Constants, typlen, and scalarOIDToArrayOID mappings.
	if OIDDate != 1082 || OIDTimestamp != 1114 || OIDTimestamptz != 1184 {
		t.Fatalf("OID constants = (%d, %d, %d), want (1082, 1114, 1184)", OIDDate, OIDTimestamp, OIDTimestamptz)
	}
	if got := oidTypeSize(OIDDate); got != 4 {
		t.Fatalf("oidTypeSize(OIDDate) = %d, want 4", got)
	}
	if got := oidTypeSize(OIDTimestamp); got != 8 {
		t.Fatalf("oidTypeSize(OIDTimestamp) = %d, want 8", got)
	}
	if got := oidTypeSize(OIDTimestamptz); got != 8 {
		t.Fatalf("oidTypeSize(OIDTimestamptz) = %d, want 8", got)
	}
	if got := scalarOIDToArrayOID(OIDDate); got != OIDDateArray {
		t.Fatalf("scalarOIDToArrayOID(OIDDate) = %d, want %d", got, OIDDateArray)
	}
	if got := scalarOIDToArrayOID(OIDTimestamp); got != OIDTimestampArray {
		t.Fatalf("scalarOIDToArrayOID(OIDTimestamp) = %d, want %d", got, OIDTimestampArray)
	}
	if got := scalarOIDToArrayOID(OIDTimestamptz); got != OIDTimestamptzArray {
		t.Fatalf("scalarOIDToArrayOID(OIDTimestamptz) = %d, want %d", got, OIDTimestamptzArray)
	}

	// 2. declaredTemporalOID / rowColDefToOID / rowColDefToParamOID (incl. non-temporal & uint64).
	for _, tc := range []struct {
		decl    string
		wantOID uint32
		wantOK  bool
	}{
		{"DATE", OIDDate, true},
		{" date ", OIDDate, true},
		{"TIMESTAMP", OIDTimestamp, true},
		{"TIMESTAMP(6)", OIDTimestamp, true},
		{"TIMESTAMP WITHOUT TIME ZONE", OIDTimestamp, true},
		{"TIMESTAMP(3) WITHOUT TIME ZONE", OIDTimestamp, true},
		{"TIMESTAMPTZ", OIDTimestamptz, true},
		{"TIMESTAMPTZ(3)", OIDTimestamptz, true},
		{"TIMESTAMP WITH TIME ZONE", OIDTimestamptz, true},
		{"timestamp(3) with time zone", OIDTimestamptz, true},
		{"TEXT", 0, false},
		{"UUID", 0, false},
		{"", 0, false},
	} {
		got, ok := declaredTemporalOID(tc.decl)
		if got != tc.wantOID || ok != tc.wantOK {
			t.Fatalf("declaredTemporalOID(%q) = (%d, %v), want (%d, %v)", tc.decl, got, ok, tc.wantOID, tc.wantOK)
		}
		sc := collections.RowColumnDef{Type: collections.RowColString, DeclaredType: tc.decl}
		if tc.wantOK {
			if got := rowColDefToOID(sc); got != tc.wantOID {
				t.Fatalf("rowColDefToOID(%q) = %d, want %d", tc.decl, got, tc.wantOID)
			}
			if got := rowColDefToParamOID(sc); got != tc.wantOID {
				t.Fatalf("rowColDefToParamOID(%q) = %d, want %d", tc.decl, got, tc.wantOID)
			}
		}
	}
	if got := rowColDefToOID(collections.RowColumnDef{Type: collections.RowColString}); got != OIDText {
		t.Fatalf("rowColDefToOID(plain string) = %d, want OIDText(%d)", got, OIDText)
	}
	if got := rowColDefToOID(collections.RowColumnDef{Type: collections.RowColUint64}); got != OIDText {
		t.Fatalf("rowColDefToOID(uint64) = %d, want OIDText(%d)", got, OIDText)
	}
	if got := rowColDefToParamOID(collections.RowColumnDef{Type: collections.RowColUint64}); got != OIDInt8 {
		t.Fatalf("rowColDefToParamOID(uint64) = %d, want OIDInt8(%d)", got, OIDInt8)
	}

	// 3. Direct binary codec round-trips and error SQLSTATEs.
	t.Run("binary_codecs_and_errors", func(t *testing.T) {
		epochTS := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
		preTS := time.Date(1999, 12, 31, 23, 59, 59, 500_000_000, time.UTC)
		postTS := time.Date(2026, 12, 7, 1, 2, 3, 456_789_000, time.UTC)
		tzTS := time.Date(2026, 12, 7, 1, 2, 3, 123_000_000, time.FixedZone("+05:30", 5*3600+1800))

		// Epoch -> 0
		b, err := appendEncodedQueryValueBinary(nil, query.StringValue("2000-01-01 00:00:00+00"), OIDTimestamptz)
		if err != nil || len(b) != 8 || int64(binary.BigEndian.Uint64(b)) != 0 {
			t.Fatalf("epoch timestamptz encode = (%x, %v), want 0", b, err)
		}
		if b2, err := appendEncodedBinary(nil, "2000-01-01 00:00:00+00", OIDTimestamptz); err != nil || !bytes.Equal(b, b2) {
			t.Fatalf("appendEncodedBinary epoch mismatch = (%x, %v), want %x", b2, err, b)
		}
		pv, _, err := decodeParamValueBinary(b, OIDTimestamptz, nil)
		if err != nil || pv.Val.AsString() != "2000-01-01 00:00:00+00" {
			t.Fatalf("epoch timestamptz decode = (%q, %v), want 2000-01-01 00:00:00+00", pv.Val.AsString(), err)
		}

		// Pre-2000 negative timestamp
		b, err = appendEncodedQueryValueBinary(nil, query.StringValue("1999-12-31 23:59:59.5"), OIDTimestamp)
		if err != nil || len(b) != 8 || int64(binary.BigEndian.Uint64(b)) != pgMicros(preTS) || pgMicros(preTS) != -500_000 {
			t.Fatalf("pre-2000 timestamp encode = (%x, %v), want -500000", b, err)
		}
		pv, _, err = decodeParamValueBinary(b, OIDTimestamp, nil)
		if err != nil || pv.Val.AsString() != "1999-12-31 23:59:59.5" {
			t.Fatalf("pre-2000 timestamp decode = (%q, %v), want 1999-12-31 23:59:59.5", pv.Val.AsString(), err)
		}
		_ = epochTS

		// Post-2000 timestamp with microseconds
		b, err = appendEncodedQueryValueBinary(nil, query.StringValue("2026-12-07 01:02:03.456789"), OIDTimestamp)
		if err != nil || int64(binary.BigEndian.Uint64(b)) != pgMicros(postTS) {
			t.Fatalf("post-2000 timestamp encode = (%x, %v), want %d", b, err, pgMicros(postTS))
		}

		// TIMESTAMPTZ converts explicit offset to UTC instant; TIMESTAMP preserves wall clock.
		bTZ, err := appendEncodedQueryValueBinary(nil, query.StringValue("2026-12-07 01:02:03.123+05:30"), OIDTimestamptz)
		if err != nil || int64(binary.BigEndian.Uint64(bTZ)) != pgMicros(tzTS) {
			t.Fatalf("tz timestamptz encode = (%x, %v), want %d", bTZ, err, pgMicros(tzTS))
		}
		pv, _, err = decodeParamValueBinary(bTZ, OIDTimestamptz, nil)
		if err != nil || pv.Val.AsString() != "2026-12-06 19:32:03.123+00" {
			t.Fatalf("tz timestamptz decode = (%q, %v), want 2026-12-06 19:32:03.123+00", pv.Val.AsString(), err)
		}
		bWall, err := appendEncodedQueryValueBinary(nil, query.StringValue("2026-12-07 01:02:03.123+05:30"), OIDTimestamp)
		wantWall := pgMicros(time.Date(2026, 12, 7, 1, 2, 3, 123_000_000, time.UTC))
		if err != nil || int64(binary.BigEndian.Uint64(bWall)) != wantWall {
			t.Fatalf("wall timestamp encode = (%x, %v), want %d", bWall, err, wantWall)
		}

		// FormatPGTimestampW7 outputs (±HH, ±HH:MM, ±HH:MM:SS) parse cleanly as pgx-compatible timestamptz.
		for _, off := range []int{0, 5*3600 + 1800, -4 * 3600, 3*3600 + 15*60 + 45} {
			z := time.FixedZone("z", off)
			s := query.FormatPGTimestampW7(postTS.In(z), true)
			if _, ok := parsePGXCompatibleTimestamp(s, true); !ok {
				t.Fatalf("FormatPGTimestampW7(%d) = %q failed pgx-compatible parse", off, s)
			}
		}

		// DATE encode/decode (epoch, pre-2000, Unix epoch, post-2000)
		for _, tc := range []struct {
			s    string
			days int32
		}{
			{"2000-01-01", 0},
			{"1999-12-31", -1},
			{"1970-01-01", -10957},
			{"2026-12-07", 9837},
		} {
			b, err := appendEncodedQueryValueBinary(nil, query.StringValue(tc.s), OIDDate)
			if err != nil || len(b) != 4 || int32(binary.BigEndian.Uint32(b)) != tc.days {
				t.Fatalf("date %s encode = (%x, %v), want %d", tc.s, b, err, tc.days)
			}
			if b2, err := appendEncodedBinary(nil, tc.s, OIDDate); err != nil || !bytes.Equal(b, b2) {
				t.Fatalf("appendEncodedBinary date %s mismatch = (%x, %v), want %x", tc.s, b2, err, b)
			}
			pv, _, err := decodeParamValueBinary(b, OIDDate, nil)
			if err != nil || pv.Val.AsString() != tc.s {
				t.Fatalf("date %s decode = (%q, %v), want %q", tc.s, pv.Val.AsString(), err, tc.s)
			}
		}

		// NULL remains SQL NULL.
		pvNull, _, err := decodeParamValue(nil, true, OIDTimestamptz, FormatBinary, nil)
		if err != nil || pvNull.Val.Kind != query.KindNull {
			t.Fatalf("decodeParamValue NULL = (%+v, %v), want KindNull", pvNull, err)
		}

		// ±infinity -> 0A000 on encode and decode.
		for _, inf := range []string{"infinity", "-infinity", "+infinity", "INFINITY"} {
			for _, oid := range []uint32{OIDTimestamp, OIDTimestamptz, OIDDate} {
				_, err := appendEncodedQueryValueBinary(nil, query.StringValue(inf), oid)
				assertPGErrorCode(t, err, SQLStateFeatureNotSupported, "encode infinity oid")
			}
		}
		for _, infBytes := range [][]byte{
			binary.BigEndian.AppendUint64(nil, uint64(math.MaxInt64)),
			binary.BigEndian.AppendUint64(nil, 1<<63),
		} {
			_, _, err := decodeParamValueBinary(infBytes, OIDTimestamptz, nil)
			assertPGErrorCode(t, err, SQLStateFeatureNotSupported, "decode binary timestamptz infinity")
			_, _, err = decodeParamValueBinary(infBytes, OIDTimestamp, nil)
			assertPGErrorCode(t, err, SQLStateFeatureNotSupported, "decode binary timestamp infinity")
		}
		for _, infBytes := range [][]byte{
			binary.BigEndian.AppendUint32(nil, uint32(math.MaxInt32)),
			binary.BigEndian.AppendUint32(nil, 1<<31),
		} {
			_, _, err := decodeParamValueBinary(infBytes, OIDDate, nil)
			assertPGErrorCode(t, err, SQLStateFeatureNotSupported, "decode binary date infinity")
		}

		// Malformed text on binary output -> 22P02.
		for _, bad := range []struct {
			oid uint32
			val string
		}{
			{OIDTimestamp, "not-a-timestamp"},
			{OIDTimestamptz, "not-a-timestamptz"},
			{OIDDate, "not-a-date"},
			{OIDDate, "2026-12-07 01:02:03"},
			{OIDDate, "2026-02-30"},
		} {
			_, err := appendEncodedQueryValueBinary(nil, query.StringValue(bad.val), bad.oid)
			assertPGErrorCode(t, err, SQLStateInvalidTextRepr, "malformed binary output")
		}

		// Out-of-range date day-count / timestamp micros -> 22003.
		for _, over := range []string{"6000000-01-01", "-6000000-01-01"} {
			_, err := appendEncodedQueryValueBinary(nil, query.StringValue(over), OIDDate)
			assertPGErrorCode(t, err, "22003", "date overflow "+over)
		}
		for _, over := range []string{"300000-01-01 00:00:00", "-300000-01-01 00:00:00"} {
			_, err := appendEncodedQueryValueBinary(nil, query.StringValue(over), OIDTimestamptz)
			assertPGErrorCode(t, err, "22003", "timestamptz overflow "+over)
		}

		// Wrong binary length on decode -> 22023 (distinct from OIDUUID's 22P02).
		for _, tc := range []struct {
			oid  uint32
			data []byte
		}{
			{OIDTimestamp, []byte{1, 2, 3}},
			{OIDTimestamptz, []byte{1, 2, 3, 4}},
			{OIDDate, []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		} {
			_, _, err := decodeParamValueBinary(tc.data, tc.oid, nil)
			assertPGErrorCode(t, err, SQLStateInvalidParameter, "wrong binary length")
		}
	})

	// 4. End-to-end pgwire server checks mirroring Luxo's _migrations table.
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	ddl := `CREATE TABLE "_migrations" (
		"id" BIGSERIAL NOT NULL PRIMARY KEY,
		"name" TEXT NOT NULL,
		"applied_at" TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		"ts" TIMESTAMP,
		"ts_p3" TIMESTAMPTZ(3),
		"ts_wtz" TIMESTAMP WITH TIME ZONE,
		"ts_wotz" TIMESTAMP WITHOUT TIME ZONE,
		"d" DATE
	)`
	if res := c.simpleQuery(ddl); res.err != nil {
		t.Fatalf("CREATE TABLE _migrations: %v", res.err)
	}

	if res := c.simpleQuery(`INSERT INTO "_migrations" ("name", "ts", "ts_p3", "ts_wtz", "ts_wotz", "d") VALUES (
		'20261221_001_init.sql',
		'2026-12-07 01:02:03.456789',
		'2026-12-07 01:02:03.123+05:30',
		'2026-12-07 01:02:03-04',
		'2026-12-07 01:02:03',
		'2026-12-07'
	)`); res.err != nil {
		t.Fatalf("INSERT row 1: %v", res.err)
	}

	if res := c.simpleQuery(`INSERT INTO "_migrations" ("name", "applied_at", "ts", "ts_p3", "ts_wtz", "ts_wotz", "d") VALUES (
		'19991231_000_pre_epoch.sql',
		'1999-12-31 23:59:59.5+00',
		'1999-12-31 23:59:59.5',
		NULL,
		'1995-06-15 08:30:00-05:00',
		NULL,
		'1999-12-31'
	)`); res.err != nil {
		t.Fatalf("INSERT row 2: %v", res.err)
	}

	// ParameterDescription OIDs and binary parameter INSERT round-trip.
	binAppliedAt := binary.BigEndian.AppendUint64(nil, uint64(pgMicros(time.Date(1998, 5, 1, 12, 0, 0, 250_000_000, time.UTC))))
	binTS := binary.BigEndian.AppendUint64(nil, uint64(pgMicros(time.Date(2024, 2, 29, 6, 30, 0, 0, time.UTC))))
	negDays := int32(-365) // 1999-01-01
	binDate := binary.BigEndian.AppendUint32(nil, uint32(negDays))
	c.writeParse("ins_bin", `INSERT INTO "_migrations" ("name", "applied_at", "ts", "d") VALUES ($1, $2, $3, $4)`, nil)
	c.writeDescribe('S', "ins_bin")
	c.writeBind("ins_bin_p", "ins_bin",
		[]int16{FormatText, FormatBinary, FormatBinary, FormatBinary},
		[][]byte{[]byte("bin_param_row"), binAppliedAt, binTS, binDate},
		nil)
	c.writeExecute("ins_bin_p", 0)
	c.writeSync()
	insRes := c.readUntilReady(t)
	if insRes.err != nil || !insRes.parsed || !insRes.bound {
		t.Fatalf("extended binary INSERT failed: err=%v parsed=%v bound=%v paramOIDs=%v", insRes.err, insRes.parsed, insRes.bound, insRes.paramOIDs)
	}
	wantParamOIDs := []uint32{OIDText, OIDTimestamptz, OIDTimestamp, OIDDate}
	if len(insRes.paramOIDs) != len(wantParamOIDs) {
		t.Fatalf("paramOIDs = %v, want %v", insRes.paramOIDs, wantParamOIDs)
	}
	for i := range wantParamOIDs {
		if insRes.paramOIDs[i] != wantParamOIDs[i] {
			t.Fatalf("paramOIDs[%d] = %d, want %d (all=%v)", i, insRes.paramOIDs[i], wantParamOIDs[i], insRes.paramOIDs)
		}
	}

	// Simple query RowDescription (OIDs + typlen) and text-format scan.
	cols, rows, err := c.simpleQueryRawCols(`SELECT "name", "applied_at", "ts", "ts_p3", "ts_wtz", "ts_wotz", "d" FROM "_migrations" ORDER BY "id"`)
	if err != nil {
		t.Fatalf("SELECT _migrations: %v", err)
	}
	wantCols := []rawColDesc{
		{Name: "name", OID: OIDText, TypLen: -1},
		{Name: "applied_at", OID: OIDTimestamptz, TypLen: 8},
		{Name: "ts", OID: OIDTimestamp, TypLen: 8},
		{Name: "ts_p3", OID: OIDTimestamptz, TypLen: 8},
		{Name: "ts_wtz", OID: OIDTimestamptz, TypLen: 8},
		{Name: "ts_wotz", OID: OIDTimestamp, TypLen: 8},
		{Name: "d", OID: OIDDate, TypLen: 4},
	}
	if len(cols) != len(wantCols) {
		t.Fatalf("RowDescription col count = %d, want %d (%+v)", len(cols), len(wantCols), cols)
	}
	for i, want := range wantCols {
		if cols[i].Name != want.Name || cols[i].OID != want.OID || cols[i].TypLen != want.TypLen {
			t.Fatalf("col[%d] = %+v, want %+v", i, cols[i], want)
		}
	}
	if len(rows) != 3 {
		t.Fatalf("row count = %d, want 3", len(rows))
	}

	if _, ok := parsePGXCompatibleTimestamp(string(rows[0][1]), true); !ok {
		t.Fatalf("row0 applied_at (NOW() default) %q did not parse as pgx timestamptz", rows[0][1])
	}
	if _, ok := parsePGXCompatibleTimestamp(string(rows[0][2]), false); !ok {
		t.Fatalf("row0 ts %q did not parse as pgx timestamp", rows[0][2])
	}
	if _, ok := parsePGXCompatibleTimestamp(string(rows[0][3]), true); !ok {
		t.Fatalf("row0 ts_p3 %q did not parse as pgx timestamptz", rows[0][3])
	}
	if _, ok := parsePGXCompatibleTimestamp(string(rows[0][4]), true); !ok {
		t.Fatalf("row0 ts_wtz %q did not parse as pgx timestamptz", rows[0][4])
	}
	if _, ok := parsePGXCompatibleTimestamp(string(rows[0][5]), false); !ok {
		t.Fatalf("row0 ts_wotz %q did not parse as pgx timestamp", rows[0][5])
	}
	if string(rows[0][6]) != "2026-12-07" {
		t.Fatalf("row0 d = %q, want %q", rows[0][6], "2026-12-07")
	}

	if rows[1][3] != nil || rows[1][5] != nil {
		t.Fatalf("row1 nullable cols = (%v, %v), want (nil, nil)", rows[1][3], rows[1][5])
	}
	if string(rows[1][6]) != "1999-12-31" {
		t.Fatalf("row1 d = %q, want %q", rows[1][6], "1999-12-31")
	}
	if string(rows[2][0]) != "bin_param_row" || string(rows[2][1]) != "1998-05-01 12:00:00.25+00" || string(rows[2][2]) != "2024-02-29 06:30:00" || string(rows[2][6]) != "1999-01-01" {
		t.Fatalf("row2 binary-inserted text = %q", rows[2])
	}

	// Extended protocol binary result format round-trip across all 3 rows (incl. NULLs & pre-2000).
	c.writeParse("sel_bin", `SELECT "applied_at", "ts", "ts_p3", "ts_wtz", "ts_wotz", "d" FROM "_migrations" ORDER BY "id"`, nil)
	c.writeBind("sel_bin_p", "sel_bin", nil, nil, []int16{FormatBinary})
	c.writeDescribe('P', "sel_bin_p")
	c.writeExecute("sel_bin_p", 0)
	c.writeSync()
	binRes := c.readUntilReady(t)
	if binRes.err != nil || !binRes.parsed || !binRes.bound {
		t.Fatalf("extended binary SELECT failed: %+v", binRes)
	}
	if len(binRes.rows) != 3 {
		t.Fatalf("binary SELECT row count = %d, want 3", len(binRes.rows))
	}
	// Row 1 (index 1): pre-2000 + NULLs.
	if got := int64(binary.BigEndian.Uint64(binRes.rows[1][0])); got != -500_000 {
		t.Fatalf("row1 binary applied_at = %d, want -500000", got)
	}
	if got := int64(binary.BigEndian.Uint64(binRes.rows[1][1])); got != -500_000 {
		t.Fatalf("row1 binary ts = %d, want -500000", got)
	}
	if binRes.rows[1][2] != nil || binRes.rows[1][4] != nil {
		t.Fatalf("row1 binary NULLs = (%v, %v), want (nil, nil)", binRes.rows[1][2], binRes.rows[1][4])
	}
	if got := int32(binary.BigEndian.Uint32(binRes.rows[1][5])); got != -1 {
		t.Fatalf("row1 binary date = %d, want -1", got)
	}
	// Row 2 (index 2): exact binary round-trip match with inserted bytes.
	if !bytes.Equal(binRes.rows[2][0], binAppliedAt) {
		t.Fatalf("row2 binary applied_at = %x, want %x", binRes.rows[2][0], binAppliedAt)
	}
	if !bytes.Equal(binRes.rows[2][1], binTS) {
		t.Fatalf("row2 binary ts = %x, want %x", binRes.rows[2][1], binTS)
	}
	if !bytes.Equal(binRes.rows[2][5], binDate) {
		t.Fatalf("row2 binary d = %x, want %x", binRes.rows[2][5], binDate)
	}
}
