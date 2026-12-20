package pgwire

import (
	"encoding/binary"
	"testing"
)

func TestBoundPortalReplacement(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	for _, q := range []string{"CREATE TABLE sample (id BIGINT PRIMARY KEY,v TEXT NOT NULL)", "INSERT INTO sample VALUES (1,'one'),(2,'two'),(3,'three')"} {
		if r := c.simpleQuery(q); r.err != nil {
			t.Fatal(r.err)
		}
	}
	const point = "SELECT v FROM sample WHERE id=$1"
	row := func(want string) {
		t.Helper()
		typ, b, err := c.readMsg()
		if err != nil || typ != respDataRow {
			t.Fatalf("expected row, got %q %x %v", typ, b, err)
		}
		if got := parseDataRow(b); len(got) != 1 || string(got[0]) != want {
			t.Fatalf("got %x want %x", got, want)
		}
	}
	bind := func(name, key string, formats ...int16) { c.writeBind(name, "", nil, [][]byte{[]byte(key)}, formats) }
	c.writeParse("", point, []uint32{0})
	bind("old", "1")
	c.writeParse("", point, []uint32{OIDInt4})
	c.writeExecute("old", 1)
	c.writeExecute("old", 0)
	c.writeClose('P', "old")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respParseComplete)
	row("one")
	expectMsg(t, c, respPortalSuspended)
	expectCommandComplete(t, c, "SELECT 0")
	expectMsg(t, c, respCloseComplete)
	expectReady(t, c, 'I')

	c.writeParse("", "SELECT id FROM sample WHERE id >= $1 ORDER BY id", []uint32{OIDInt8})
	bind("a", "1", 1)
	bind("b", "2")
	c.writeParse("", point, []uint32{OIDInt4})
	c.writeExecute("a", 1)
	c.writeExecute("a", 0)
	c.writeClose('P', "a")
	c.writeExecute("b", 1)
	c.writeExecute("b", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respParseComplete)
	for i := uint64(1); i <= 3; i++ {
		row(string(binary.BigEndian.AppendUint64(nil, i)))
		if i == 1 {
			expectMsg(t, c, respPortalSuspended)
		}
	}
	expectCommandComplete(t, c, "SELECT 2")
	expectMsg(t, c, respCloseComplete)
	row("2")
	expectMsg(t, c, respPortalSuspended)
	row("3")
	expectCommandComplete(t, c, "SELECT 1")
	expectReady(t, c, 'I')

	bind("", "1")
	c.writeParse("", point, nil)
	bind("", "2")
	c.writeClose('S', "")
	c.writeExecute("", 1)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	expectMsg(t, c, respCloseComplete)
	row("two")
	expectMsg(t, c, respPortalSuspended)
	expectReady(t, c, 'I')
}

func TestMissingPortalOperations(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	for _, op := range []string{"execute", "describe", "close"} {
		t.Run(op, func(t *testing.T) {
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()
			switch op {
			case "execute":
				c.writeExecute("missing", 0)
			case "describe":
				c.writeDescribe('P', "missing")
			case "close":
				c.writeClose('P', "missing")
			}
			if op != "close" {
				c.writeParse("", "SELECT 1", nil)
			}
			c.writeSync()
			if op == "close" {
				expectMsg(t, c, respCloseComplete)
			} else {
				typ, b, err := c.readMsg()
				if err != nil || typ != respError || parseErrorPayload(b).Code != "34000" {
					t.Fatalf("unexpected %q %q %v", typ, b, err)
				}
			}
			expectReady(t, c, 'I')
			if r := c.simpleQuery("SELECT 1"); r.err != nil || len(r.rows) != 1 {
				t.Fatalf("recovery: %+v", r)
			}
		})
	}
}
