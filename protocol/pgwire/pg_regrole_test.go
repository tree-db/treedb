package pgwire

import (
	"bytes"
	"encoding/binary"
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
