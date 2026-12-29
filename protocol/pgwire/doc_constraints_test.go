package pgwire

import (
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func startDocConstraintsWALTestServer(t *testing.T, cfg Config) string {
	t.Helper()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open WAL owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	srv := New(mgr, cfg)
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = owner.Close()
		t.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		<-done
		_ = mgr.Close()
		_ = owner.Close()
	})
	return ln.Addr().String()
}

func TestPGWire_DocConstraints(t *testing.T) {
	formats := []struct {
		name    string
		withOpt string
	}{
		{name: "template_v1", withOpt: ""},
		{name: "json", withOpt: " WITH (document_format = 'json')"},
		{name: "bson", withOpt: " WITH (document_format = 'bson')"},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			addr := startDocConstraintsWALTestServer(t, Config{})
			c := dialPG(t, "tcp", addr, false)
			defer c.close()

			mustTag := func(q, want string) {
				t.Helper()
				if res := c.simpleQuery(q); res.err != nil || res.tag != want {
					t.Fatalf("%s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
				}
			}
			mustCode := func(q, wantCode string) {
				t.Helper()
				res := c.simpleQuery(q)
				if res.err == nil || res.err.Code != wantCode {
					t.Fatalf("%s: err=%+v, want SQLSTATE %s", q, res.err, wantCode)
				}
			}

			// Exact tb-perf schema on ENGINE = document.
			mustTag(fmt.Sprintf(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL DEFAULT 0) ENGINE = document%s`, tc.withOpt), "CREATE TABLE")
			mustTag(fmt.Sprintf(`CREATE TABLE transfers (id BIGSERIAL PRIMARY KEY, source_id BIGINT NOT NULL, dest_id BIGINT NOT NULL, amount BIGINT NOT NULL) ENGINE = document%s`, tc.withOpt), "CREATE TABLE")

			// Simple query: insert, duplicate PK -> 23505, NOT NULL -> 23502, DEFAULT.
			mustTag(`INSERT INTO accounts (id) VALUES (1)`, "INSERT 0 1")
			mustCode(`INSERT INTO accounts (id, balance) VALUES (1, 100)`, SQLStateUniqueViolation)
			mustCode(`INSERT INTO accounts (id, balance) VALUES (NULL, 100)`, SQLStateNotNullViolation)
			mustCode(`INSERT INTO accounts (id, balance) VALUES (2, NULL)`, SQLStateNotNullViolation)
			mustCode(`UPDATE accounts SET balance = NULL WHERE id = 1`, SQLStateNotNullViolation)
			mustTag(`INSERT INTO accounts (id, balance) VALUES (2, 1000)`, "INSERT 0 1")
			mustTag(`UPDATE accounts SET balance = 500 WHERE id = 1`, "UPDATE 1")

			// Extended query ($1/$2/$3, matching pgwire-pipeline-bench pipeline mode).
			c.parseStmt(t, "ins_acc", `INSERT INTO accounts (id, balance) VALUES ($1, $2)`, []uint32{OIDInt8, OIDInt8})
			c.parseStmt(t, "upd_acc", `UPDATE accounts SET balance = balance + $1 WHERE id = $2`, []uint32{OIDInt8, OIDInt8})
			c.parseStmt(t, "ins_xfer", `INSERT INTO transfers (source_id, dest_id, amount) VALUES ($1, $2, $3)`, []uint32{OIDInt8, OIDInt8, OIDInt8})
			c.parseStmt(t, "sel_bal", `SELECT balance FROM accounts WHERE id = $1`, []uint32{OIDInt8})

			// Extended INSERT success + duplicate 23505 + NULL 23502.
			if res := c.execExtended(t, "ins_acc", nil, [][]byte{[]byte("3"), []byte("1000")}, nil, 0); res.err != nil || res.tag != "INSERT 0 1" {
				t.Fatalf("ext ins_acc(3, 1000): tag=%q err=%+v", res.tag, res.err)
			}
			if res := c.execExtended(t, "ins_acc", nil, [][]byte{[]byte("3"), []byte("999")}, nil, 0); res.err == nil || res.err.Code != SQLStateUniqueViolation {
				t.Fatalf("ext ins_acc dup: err=%+v, want %s", res.err, SQLStateUniqueViolation)
			}
			if res := c.execExtended(t, "ins_acc", nil, [][]byte{[]byte("4"), nil}, nil, 0); res.err == nil || res.err.Code != SQLStateNotNullViolation {
				t.Fatalf("ext ins_acc null balance: err=%+v, want %s", res.err, SQLStateNotNullViolation)
			}

			// Transactional transfer via extended queries.
			mustTag(`BEGIN`, "BEGIN")
			if res := c.execExtended(t, "upd_acc", nil, [][]byte{[]byte("-200"), []byte("2")}, nil, 0); res.err != nil || res.tag != "UPDATE 1" {
				t.Fatalf("ext debit: tag=%q err=%+v", res.tag, res.err)
			}
			if res := c.execExtended(t, "upd_acc", nil, [][]byte{[]byte("200"), []byte("3")}, nil, 0); res.err != nil || res.tag != "UPDATE 1" {
				t.Fatalf("ext credit: tag=%q err=%+v", res.tag, res.err)
			}
			if res := c.execExtended(t, "ins_xfer", nil, [][]byte{[]byte("2"), []byte("3"), []byte("200")}, nil, 0); res.err != nil || res.tag != "INSERT 0 1" {
				t.Fatalf("ext ins_xfer: tag=%q err=%+v", res.tag, res.err)
			}
			mustTag(`COMMIT`, "COMMIT")

			// Verify extended SELECT balance values.
			checkBal := func(id, want string) {
				t.Helper()
				res := c.execExtended(t, "sel_bal", nil, [][]byte{[]byte(id)}, nil, 0)
				if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != want {
					t.Fatalf("sel_bal(%s): rows=%q err=%+v, want %q", id, res.rows, res.err, want)
				}
			}
			checkBal("1", "500")
			checkBal("2", "800")
			checkBal("3", "1200")

			// Verify SUM(balance) conservation and BIGSERIAL id.
			sumRes := c.simpleQuery(`SELECT SUM(balance) FROM accounts`)
			if sumRes.err != nil || len(sumRes.rows) != 1 || string(sumRes.rows[0][0]) != "2500" {
				t.Fatalf("SUM(balance): rows=%q err=%+v, want 2500", sumRes.rows, sumRes.err)
			}
			xferRes := c.simpleQuery(`SELECT id, source_id, dest_id, amount FROM transfers`)
			if xferRes.err != nil || len(xferRes.rows) != 1 ||
				string(xferRes.rows[0][0]) != "1" ||
				string(xferRes.rows[0][1]) != "2" ||
				string(xferRes.rows[0][2]) != "3" ||
				string(xferRes.rows[0][3]) != "200" {
				t.Fatalf("transfers: rows=%q err=%+v, want [(1, 2, 3, 200)]", xferRes.rows, xferRes.err)
			}

			// Combined DocumentConstraints + secondary UNIQUE on ENGINE = document.
			mustTag(fmt.Sprintf(`CREATE TABLE users_dc (id BIGSERIAL PRIMARY KEY, email TEXT NOT NULL UNIQUE, note TEXT NOT NULL DEFAULT 'new') ENGINE = document%s`, tc.withOpt), "CREATE TABLE")
			mustTag(`INSERT INTO users_dc (email) VALUES ('a@example.com')`, "INSERT 0 1")
			mustTag(`INSERT INTO users_dc (email, note) VALUES ('b@example.com', 'orig')`, "INSERT 0 1")
			mustTag(`INSERT INTO users_dc (email, note) VALUES ('a@example.com', 'skip') ON CONFLICT (email) DO NOTHING`, "INSERT 0 0")
			mustTag(`INSERT INTO users_dc (email, note) VALUES ('a@example.com', 'up') ON CONFLICT (email) DO UPDATE SET note = EXCLUDED.note`, "INSERT 0 1")
			mustCode(`UPDATE users_dc SET email = 'b@example.com' WHERE email = 'a@example.com'`, SQLStateUniqueViolation)
			mustCode(`INSERT INTO users_dc (id, email, note) VALUES (1, 'c@example.com', 'tmp') ON CONFLICT (id) DO UPDATE SET email = 'b@example.com'`, SQLStateUniqueViolation)
			uRes := c.simpleQuery(`SELECT id, email, note FROM users_dc WHERE email = 'a@example.com'`)
			if uRes.err != nil || len(uRes.rows) != 1 || string(uRes.rows[0][0]) != "1" || string(uRes.rows[0][2]) != "up" {
				t.Fatalf("users_dc a: rows=%q err=%+v, want [(1, a@example.com, up)]", uRes.rows, uRes.err)
			}
		})
	}
}
