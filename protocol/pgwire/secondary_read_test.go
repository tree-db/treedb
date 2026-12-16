package pgwire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func TestPGWire_SecondaryPreparedBinaryParity(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	exec := func(t *testing.T, sql string) {
		t.Helper()
		if result := c.simpleQuery(sql); result.err != nil {
			t.Fatalf("%s: %v", sql, result.err)
		}
	}
	exec(t, "CREATE TABLE bench (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL)")
	seedCopyBinary(t, c, "bench", 0, 384, 128, 128)
	exec(t, "CREATE INDEX bench_bucket_id ON bench (bucket, id)")

	for _, variant := range []struct {
		name string
		cols string
	}{
		{"covered", "id, bucket"},
		{"payload", "id, bucket, payload"},
	} {
		for _, pred := range []struct {
			name string
			eq   string
		}{
			{"eligible", "bucket = $1"},
			{"fallback", "bucket + 0 = $1"},
		} {
			c.writeParse(variant.name+"_"+pred.name,
				"SELECT "+variant.cols+" FROM bench WHERE "+pred.eq+" AND id >= $2 AND id < $3 ORDER BY id",
				[]uint32{OIDInt8, OIDInt8, OIDInt8})
			c.writeSync()
			expectMsg(t, c, respParseComplete)
			expectReady(t, c, 'I')
		}
	}

	query := func(t *testing.T, name string, wantCols int, args [][]byte, wantIDs []int64) {
		t.Helper()
		fmts := []int16{FormatBinary}
		c.writeBind("", name, fmts, args, fmts)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(t, c, respBindComplete)
		for _, id := range wantIDs {
			typ, payload, err := c.readMsg()
			if err != nil || typ != respDataRow {
				t.Fatalf("%s id %d: response %q, err=%v, payload=%x", name, id, typ, err, payload)
			}
			row := parseDataRow(payload)
			if len(row) != wantCols || len(row[0]) != 8 || len(row[1]) != 8 {
				t.Fatalf("%s id %d: invalid binary row shape %v", name, id, row)
			}
			if got := int64(binary.BigEndian.Uint64(row[0])); got != id {
				t.Fatalf("%s id=%d, want %d", name, got, id)
			}
			if got := int64(binary.BigEndian.Uint64(row[1])); got != id%128 {
				t.Fatalf("%s id %d bucket=%d, want %d", name, id, got, id%128)
			}
			if wantCols == 3 && !bytes.Equal(row[2], makeTestPayload(id, 128)) {
				t.Fatalf("%s id %d: payload mismatch", name, id)
			}
		}
		expectCommandComplete(t, c, fmt.Sprintf("SELECT %d", len(wantIDs)))
		expectReady(t, c, 'I')
	}

	args := [][]byte{packInt64(5), packInt64(5), packInt64(261)}
	for _, mode := range []string{"indexed", "dropped", "recreated"} {
		t.Run(mode, func(t *testing.T) {
			switch mode {
			case "dropped":
				exec(t, "DROP INDEX bench_bucket_id")
			case "recreated":
				exec(t, "CREATE INDEX bench_bucket_id ON bench (bucket, id)")
			}
			for _, name := range []string{"eligible", "fallback"} {
				query(t, "covered_"+name, 2, args, []int64{5, 133})
				query(t, "payload_"+name, 3, args, []int64{5, 133})
			}
		})
	}
	query(t, "covered_eligible", 2, [][]byte{nil, packInt64(0), packInt64(256)}, nil)
	query(t, "payload_eligible", 3, [][]byte{packInt64(5), packInt64(256), packInt64(0)}, nil)

	t.Run("unsupported_transaction", func(t *testing.T) {
		for _, name := range []string{"covered_eligible", "covered_fallback"} {
			exec(t, "BEGIN")
			c.writeBind("", name, []int16{FormatBinary}, args, []int16{FormatBinary})
			c.writeExecute("", 0)
			c.writeSync()
			expectMsg(t, c, respBindComplete)
			typ, payload, err := c.readMsg()
			if err != nil || typ != respError || !bytes.Contains(payload, []byte("C0A000\x00")) {
				t.Fatalf("%s transaction: response %q, err=%v, payload=%x", name, typ, err, payload)
			}
			expectReady(t, c, 'E')
			exec(t, "ROLLBACK")
		}
	})
}
