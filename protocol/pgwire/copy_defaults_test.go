package pgwire

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"strings"
	"testing"

	"treedb.dev/collections"
)

func buildBinaryCopyPayload(rows ...[][]byte) []byte {
	var buf bytes.Buffer
	buf.Write(pgCopyBinarySignature)
	_ = binary.Write(&buf, binary.BigEndian, uint32(0)) // flags
	_ = binary.Write(&buf, binary.BigEndian, uint32(0)) // header extension len
	for _, row := range rows {
		_ = binary.Write(&buf, binary.BigEndian, int16(len(row)))
		for _, field := range row {
			if field == nil {
				_ = binary.Write(&buf, binary.BigEndian, int32(-1))
			} else {
				_ = binary.Write(&buf, binary.BigEndian, int32(len(field)))
				buf.Write(field)
			}
		}
	}
	_ = binary.Write(&buf, binary.BigEndian, int16(-1)) // trailer
	return buf.Bytes()
}

func TestPGWire_CopyOmittingDefaultedColumns(t *testing.T) {
	t.Run("text_and_binary_autocommit_and_explicit_tx", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			binary     bool
			explicitTx bool
		}{
			{name: "text_autocommit", binary: false, explicitTx: false},
			{name: "text_explicit_tx", binary: false, explicitTx: true},
			{name: "binary_autocommit", binary: true, explicitTx: false},
			{name: "binary_explicit_tx", binary: true, explicitTx: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env := startNativeTestServer(t, Config{
					DefaultEngine: "row",
					DefaultFormat: collections.DocumentFormatTemplateV1,
				})
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				if res := c.simpleQuery(`CREATE TABLE copy_def (
					id INT PRIMARY KEY DEFAULT nextval('copy_def_seq'),
					name TEXT NOT NULL,
					role TEXT NOT NULL DEFAULT 'anon',
					created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
					uid TEXT NOT NULL DEFAULT gen_random_uuid()
				)`); res.err != nil {
					t.Fatalf("CREATE TABLE copy_def: %v", res.err)
				}

				if tc.explicitTx {
					if res := c.simpleQuery(`BEGIN`); res.err != nil {
						t.Fatalf("BEGIN: %v", res.err)
					}
				}

				var copySQL string
				var payload []byte
				if tc.binary {
					copySQL = `COPY copy_def (name) FROM STDIN WITH (FORMAT binary)`
					payload = buildBinaryCopyPayload(
						[][]byte{[]byte("alice")},
						[][]byte{[]byte("bob")},
					)
				} else {
					copySQL = `COPY copy_def (name) FROM STDIN`
					payload = []byte("alice\nbob\n")
				}

				tag, pgErr, txState := runCopyIn(t, c, copySQL, payload)
				if pgErr != nil {
					t.Fatalf("COPY failed: %v (txState=%c)", pgErr, txState)
				}
				if tag != "COPY 2" {
					t.Fatalf("command tag = %q, want %q", tag, "COPY 2")
				}

				if tc.explicitTx {
					if txState != 'T' {
						t.Fatalf("txState after COPY in txn = %c, want 'T'", txState)
					}
					if res := c.simpleQuery(`COMMIT`); res.err != nil {
						t.Fatalf("COMMIT: %v", res.err)
					}
				}

				sel := c.simpleQuery(`SELECT id, name, role, created_at, uid FROM copy_def ORDER BY id`)
				if sel.err != nil {
					t.Fatalf("SELECT: %v", sel.err)
				}
				if len(sel.rows) != 2 {
					t.Fatalf("got %d rows, want 2", len(sel.rows))
				}
				wantIDs := []string{"1", "2"}
				wantNames := []string{"alice", "bob"}
				seenUID := make(map[string]bool, 2)
				for i, row := range sel.rows {
					if string(row[0]) != wantIDs[i] {
						t.Fatalf("row %d id = %q, want %q", i, row[0], wantIDs[i])
					}
					if string(row[1]) != wantNames[i] {
						t.Fatalf("row %d name = %q, want %q", i, row[1], wantNames[i])
					}
					if string(row[2]) != "anon" {
						t.Fatalf("row %d role = %q, want %q", i, row[2], "anon")
					}
					if strings.TrimSpace(string(row[3])) == "" {
						t.Fatalf("row %d created_at is empty", i)
					}
					uid := string(row[4])
					if len(uid) < 32 {
						t.Fatalf("row %d uid = %q looks invalid", i, uid)
					}
					if seenUID[uid] {
						t.Fatalf("row %d duplicate gen_random_uuid() %q", i, uid)
					}
					seenUID[uid] = true
				}
			})
		}
	})

	t.Run("not_null_default_null_rejected_without_partial_writes", func(t *testing.T) {
		env := startNativeTestServer(t, Config{
			DefaultEngine: "row",
			DefaultFormat: collections.DocumentFormatTemplateV1,
		})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE copy_nn_null (id INT PRIMARY KEY, req INT NOT NULL DEFAULT NULL)`); res.err != nil {
			t.Fatalf("CREATE TABLE: %v", res.err)
		}
		_, pgErr, _ := runCopyIn(t, c, `COPY copy_nn_null (id) FROM STDIN`, []byte("1\n2\n"))
		if pgErr == nil {
			t.Fatal("expected NOT NULL DEFAULT NULL COPY to fail")
		}
		if pgErr.Code != SQLStateNotNullViolation {
			t.Fatalf("SQLSTATE = %q, want %q (err: %v)", pgErr.Code, SQLStateNotNullViolation, pgErr)
		}

		sel := c.simpleQuery(`SELECT COUNT(*) FROM copy_nn_null`)
		if sel.err != nil {
			t.Fatalf("SELECT COUNT(*): %v", sel.err)
		}
		if len(sel.rows) != 1 || string(sel.rows[0][0]) != "0" {
			t.Fatalf("expected 0 rows after rejected COPY, got %v", sel.rows)
		}
	})

	t.Run("empty_stream_does_not_advance_sequence", func(t *testing.T) {
		for _, binaryFmt := range []bool{false, true} {
			name := "text"
			if binaryFmt {
				name = "binary"
			}
			t.Run(name, func(t *testing.T) {
				env := startNativeTestServer(t, Config{
					DefaultEngine: "row",
					DefaultFormat: collections.DocumentFormatTemplateV1,
				})
				c := dialPG(t, "tcp", env.addr, false)
				defer c.close()

				if res := c.simpleQuery(`CREATE TABLE copy_empty (id INT PRIMARY KEY DEFAULT nextval('copy_empty_seq'), name TEXT NOT NULL)`); res.err != nil {
					t.Fatalf("CREATE TABLE: %v", res.err)
				}

				var copySQL string
				var payload []byte
				if binaryFmt {
					copySQL = `COPY copy_empty (name) FROM STDIN WITH (FORMAT binary)`
					payload = buildBinaryCopyPayload()
				} else {
					copySQL = `COPY copy_empty (name) FROM STDIN`
					payload = nil
				}

				tag, pgErr, _ := runCopyIn(t, c, copySQL, payload)
				if pgErr != nil {
					t.Fatalf("empty COPY failed: %v", pgErr)
				}
				if tag != "COPY 0" {
					t.Fatalf("command tag = %q, want %q", tag, "COPY 0")
				}

				ins := c.simpleQuery(`INSERT INTO copy_empty (name) VALUES ('after') RETURNING id`)
				if ins.err != nil {
					t.Fatalf("INSERT RETURNING id: %v", ins.err)
				}
				if len(ins.rows) != 1 || string(ins.rows[0][0]) != strconv.Itoa(1) {
					t.Fatalf("first id after empty COPY = %v, want 1", ins.rows)
				}
			})
		}
	})
}
