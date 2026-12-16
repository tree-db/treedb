package pgwire

import (
	"encoding/binary"
	"reflect"
	"testing"
)

func TestPGWirePopulateViewProjectionAndSearchPath(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	exec := func(q string) {
		t.Helper()
		if res := client.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}
	for _, q := range []string{
		`CREATE TABLE shape (amount INTEGER)`,
		`CREATE VIEW inner_pop AS SELECT * FROM jsonb_populate_record(NULL::shape, '{"amount":7}')`,
		`CREATE VIEW outer_pop AS SELECT amount FROM inner_pop`,
		`CREATE SCHEMA tenant`,
		`CREATE VIEW tenant.visible_pop AS SELECT * FROM jsonb_populate_record(NULL::public.shape, '{"amount":9}')`,
	} {
		exec(q)
	}

	describeAndExecute := func(name, q, column string, value uint32) {
		t.Helper()
		client.writeParse(name, q, nil)
		client.writeDescribe('S', name)
		client.writeSync()
		desc := client.readUntilReady(t)
		if desc.err != nil || len(desc.cols) != 1 || desc.cols[0].Name != column || desc.cols[0].OID != OIDInt4 {
			t.Errorf("%s statement description: columns %+v, error %v", name, desc.cols, desc.err)
		}
		client.writeBind(name, name, nil, nil, []int16{FormatBinary})
		client.writeExecute(name, 1)
		client.writeSync()
		got := client.readUntilReady(t)
		want := [][][]byte{{binary.BigEndian.AppendUint32(nil, value)}}
		if got.err != nil || !reflect.DeepEqual(got.rows, want) {
			t.Errorf("%s limited binary portal: rows %v, error %v, want %v", name, got.rows, got.err, want)
		}
	}
	describeAndExecute("primary", `SELECT amount AS total FROM inner_pop`, "total", 7)
	describeAndExecute("nested", `SELECT * FROM outer_pop`, "amount", 7)
	describeAndExecute("join", `SELECT v.amount FROM (SELECT 1 AS k) x CROSS JOIN inner_pop v`, "amount", 7)
	describeAndExecute("extra_join", `SELECT v.amount FROM (SELECT 1 AS k) x CROSS JOIN (SELECT 2 AS j) y CROSS JOIN inner_pop v`, "amount", 7)
	exec(`BEGIN`)
	exec(`SET LOCAL search_path TO tenant, public`)
	describeAndExecute("visible_star", `SELECT * FROM visible_pop`, "amount", 9)
	describeAndExecute("visible_explicit", `SELECT amount FROM visible_pop`, "amount", 9)
	exec(`ROLLBACK`)
	describeAndExecute("qualified", `SELECT * FROM tenant.visible_pop`, "amount", 9)
}
