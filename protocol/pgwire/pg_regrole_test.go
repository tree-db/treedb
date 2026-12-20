package pgwire

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
)

func TestPGRegRoleExtendedProtocolBinaryOIDBind(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`SELECT to_regrole('postgres') = $1`,
		`SELECT pg_catalog.to_regrole('postgres') = $1`,
	} {
		c.parseStmt(t, "s_regrole_eq", q, nil)
		descPayload := append(append([]byte{'S'}, "s_regrole_eq"...), 0)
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
		for _, tc := range []struct {
			oid  uint32
			want byte
		}{
			{oid: 10, want: 1},
			{oid: 11, want: 0},
		} {
			var buf [4]byte
			binary.BigEndian.PutUint32(buf[:], tc.oid)
			r := c.execExtended(t, "s_regrole_eq", []int16{FormatBinary}, [][]byte{buf[:]}, []int16{FormatBinary}, 0)
			if r.err != nil {
				t.Fatalf("execExtended(%q, bin %d) err: %v", q, tc.oid, r.err)
			}
			if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{tc.want}) {
				t.Fatalf("execExtended(%q, bin %d) rows=%v, want [[%d]]", q, tc.oid, r.rows, tc.want)
			}
		}
	}
}

func TestPGRegRoleSumOIDCastWidensToInt8(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, stmt := range []string{
		`CREATE TABLE t_oid_sum (id INT, v BIGINT)`,
		`INSERT INTO t_oid_sum (id, v) VALUES (1, 3000000000), (2, 3000000000)`,
	} {
		r := c.simpleQuery(stmt)
		if r.err != nil {
			t.Fatalf("setup %q err: %v", stmt, r.err)
		}
	}

	const q = `SELECT SUM(v::oid) FROM t_oid_sum`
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
	if len(gotCols) != 1 || gotCols[0].OID != OIDInt8 {
		t.Fatalf("Describe(%q) cols = %+v, want OIDInt8(%d)", q, gotCols, OIDInt8)
	}
	r := c.execExtended(t, "s_sum_oid", nil, nil, []int16{FormatBinary}, 0)
	if r.err != nil {
		t.Fatalf("execExtended(%q) err: %v", q, r.err)
	}
	want := binary.BigEndian.AppendUint64(nil, 6000000000)
	if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], want) {
		t.Fatalf("rows = %x, want %x (6000000000)", r.rows, want)
	}
}

func TestPGRegRoleArgParamOIDAndNegatedOID(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`SELECT to_regrole($1)`,
		`SELECT pg_catalog.to_regrole($1)`,
	} {
		c.parseStmt(t, "s_regrole_arg", q, nil)
		descPayload := append(append([]byte{'S'}, "s_regrole_arg"...), 0)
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
				goto argDone
			case respError:
				t.Fatalf("Describe(%q) error: %v", q, parseErrorPayload(payload))
			}
		}
	argDone:
		if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDText {
			t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", q, gotParamOIDs, OIDText)
		}
		r := c.execExtended(t, "s_regrole_arg", []int16{FormatBinary}, [][]byte{[]byte("postgres")}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("execExtended(%q, \"postgres\") err: %v", q, r.err)
		}
		want := binary.BigEndian.AppendUint32(nil, 10)
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], want) {
			t.Fatalf("execExtended(%q, \"postgres\") rows = %x, want %x", q, r.rows, want)
		}
	}

	// Negated OIDOID comparison must infer OIDInt8 (not OIDOID).
	for _, q := range []string{
		`SELECT -(10::oid) = $1`,
		`SELECT -to_regrole('postgres') = $1`,
	} {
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
				goto negDone
			case respError:
				t.Fatalf("Describe(%q) error: %v", q, parseErrorPayload(payload))
			}
		}
	negDone:
		if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDInt8 {
			t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", q, gotParamOIDs, OIDInt8)
		}
		var neg10 [8]byte
		v := int64(-10)
		binary.BigEndian.PutUint64(neg10[:], uint64(v))
		r := c.execExtended(t, "s_neg_oid", []int16{FormatBinary}, [][]byte{neg10[:]}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("execExtended(%q, -10) err: %v", q, r.err)
		}
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{1}) {
			t.Fatalf("execExtended(%q, -10) rows = %v, want [[1]]", q, r.rows)
		}
	}
}

func TestPGRegRoleOIDArithmeticParamInference(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	cases := []struct {
		query string
		bind  float64
		want  float64
	}{
		{query: `SELECT 10::oid / $1`, bind: 2.5, want: 4},
		{query: `SELECT $1 / 2::oid`, bind: 2.5, want: 1.25},
	}
	for _, tc := range cases {
		c.parseStmt(t, "s_oid_div", tc.query, nil)
		descPayload := append(append([]byte{'S'}, "s_oid_div"...), 0)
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
				goto divDone
			case respError:
				t.Fatalf("Describe(%q) error: %v", tc.query, parseErrorPayload(payload))
			}
		}
	divDone:
		if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDFloat8 {
			t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", tc.query, gotParamOIDs, OIDFloat8)
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(tc.bind))
		r := c.execExtended(t, "s_oid_div", []int16{FormatBinary}, [][]byte{buf[:]}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("execExtended(%q, %v) err: %v", tc.query, tc.bind, r.err)
		}
		wantBuf := binary.BigEndian.AppendUint64(nil, math.Float64bits(tc.want))
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], wantBuf) {
			t.Fatalf("execExtended(%q, %v) rows = %x, want %x (%v)", tc.query, tc.bind, r.rows, wantBuf, tc.want)
		}
	}

	// +, -, *, % with OIDOID on the opposite side must infer OIDInt8 (20).
	intCases := []struct {
		query string
		bind  string
		want  string
	}{
		{query: `SELECT 10::oid + $1`, bind: "5", want: "15"},
		{query: `SELECT $1 + 10::oid`, bind: "5", want: "15"},
		{query: `SELECT 10::oid - $1`, bind: "12", want: "-2"},
		{query: `SELECT $1 - 10::oid`, bind: "3", want: "-7"},
		{query: `SELECT 10::oid * $1`, bind: "3", want: "30"},
		{query: `SELECT $1 * 10::oid`, bind: "3", want: "30"},
		{query: `SELECT 10::oid % $1`, bind: "3", want: "1"},
		{query: `SELECT $1 % 3::oid`, bind: "10", want: "1"},
	}
	for _, tc := range intCases {
		c.parseStmt(t, "s_oid_int", tc.query, nil)
		descPayload := append(append([]byte{'S'}, "s_oid_int"...), 0)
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
				goto intDone
			case respError:
				t.Fatalf("Describe(%q) error: %v", tc.query, parseErrorPayload(payload))
			}
		}
	intDone:
		if len(gotParamOIDs) != 1 || gotParamOIDs[0] != OIDInt8 {
			t.Fatalf("Describe(%q) paramOIDs = %v, want [%d]", tc.query, gotParamOIDs, OIDInt8)
		}
		r := c.execExtended(t, "s_oid_int", []int16{FormatText}, [][]byte{[]byte(tc.bind)}, []int16{FormatText}, 0)
		if r.err != nil {
			t.Fatalf("execExtended(%q, %q) err: %v", tc.query, tc.bind, r.err)
		}
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || string(r.rows[0][0]) != tc.want {
			t.Fatalf("execExtended(%q, %q) rows = %q, want %q", tc.query, tc.bind, r.rows, tc.want)
		}
	}

	// Bitwise ops with OIDOID on the opposite side must keep OIDInt8 (20) fallback.
	c.parseStmt(t, "s_oid_bit", `SELECT 10::oid & $1`, nil)
	descPayload := append(append([]byte{'S'}, "s_oid_bit"...), 0)
	if err := c.writeMsg(msgDescribe, descPayload); err != nil {
		t.Fatalf("write Describe: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	var gotBitOIDs []uint32
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respParamDescription:
			n := int(binary.BigEndian.Uint16(payload[:2]))
			gotBitOIDs = make([]uint32, n)
			for i := 0; i < n; i++ {
				gotBitOIDs[i] = binary.BigEndian.Uint32(payload[2+4*i : 6+4*i])
			}
		case respReadyForQuery:
			goto bitDone
		case respError:
			t.Fatalf("Describe(bitwise) error: %v", parseErrorPayload(payload))
		}
	}
bitDone:
	if len(gotBitOIDs) != 1 || gotBitOIDs[0] != OIDInt8 {
		t.Fatalf("Describe(10::oid & $1) paramOIDs = %v, want [%d]", gotBitOIDs, OIDInt8)
	}
	var negOne [8]byte
	mask := int64(-1)
	binary.BigEndian.PutUint64(negOne[:], uint64(mask))
	r := c.execExtended(t, "s_oid_bit", []int16{FormatBinary}, [][]byte{negOne[:]}, []int16{FormatText}, 0)
	if r.err != nil {
		t.Fatalf("execExtended(10::oid & -1) err: %v", r.err)
	}
	if len(r.rows) != 1 || len(r.rows[0]) != 1 || string(r.rows[0][0]) != "10" {
		t.Fatalf("execExtended(10::oid & -1) rows = %q, want \"10\"", r.rows)
	}
}
