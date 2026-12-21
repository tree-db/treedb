package pgwire

import (
	"strings"
	"testing"
)

func TestPGWire_AlterTableAddColumnIfNotExists(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustTag := func(q, want string) {
		t.Helper()
		if res := c.simpleQuery(q); res.err != nil || res.tag != want {
			t.Fatalf("%s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
		}
	}

	mustTag(`CREATE TABLE public._luxo_migration_attempt (id INT PRIMARY KEY)`, "CREATE TABLE")
	mustTag(`ALTER TABLE public._luxo_migration_attempt ADD COLUMN IF NOT EXISTS execution_binding jsonb`, "ALTER TABLE")
	mustTag(`INSERT INTO public._luxo_migration_attempt (id, execution_binding) VALUES (1, '{"ok":true}')`, "INSERT 0 1")
	mustTag(`ALTER TABLE public._luxo_migration_attempt ADD COLUMN IF NOT EXISTS execution_binding jsonb`, "ALTER TABLE")

	res := c.simpleQuery(`SELECT id, execution_binding FROM public._luxo_migration_attempt WHERE id = 1`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
		t.Fatalf("SELECT after IF NOT EXISTS no-op: %+v", res)
	}

	dupRes := c.simpleQuery(`ALTER TABLE public._luxo_migration_attempt ADD COLUMN execution_binding jsonb`)
	if dupRes.err == nil || !strings.Contains(dupRes.err.Error(), "duplicate column") {
		t.Fatalf("ADD COLUMN without IF NOT EXISTS: got err=%v, want duplicate column", dupRes.err)
	}

	// Verify transactional ADD COLUMN IF NOT EXISTS on row and document tables.
	txEnv := startNativeTestServer(t, Config{DefaultEngine: "row"})
	tc := dialPG(t, "tcp", txEnv.addr, false)
	defer tc.close()

	txMustTag := func(q, want string) {
		t.Helper()
		if res := tc.simpleQuery(q); res.err != nil || res.tag != want {
			t.Fatalf("tx %s: tag=%q err=%v, want tag %q", q, res.tag, res.err, want)
		}
	}

	txMustTag(`BEGIN`, "BEGIN")
	txMustTag(`CREATE TABLE tx_row (id INT PRIMARY KEY) ENGINE = row`, "CREATE TABLE")
	txMustTag(`ALTER TABLE tx_row ADD COLUMN IF NOT EXISTS c TEXT`, "ALTER TABLE")
	txMustTag(`ALTER TABLE tx_row ADD COLUMN IF NOT EXISTS c TEXT`, "ALTER TABLE")
	if r := tc.simpleQuery(`ALTER TABLE tx_row ADD COLUMN c TEXT`); r.err == nil || !strings.Contains(r.err.Error(), "duplicate column") {
		t.Fatalf("tx row duplicate without IF NOT EXISTS: got err=%v, want duplicate column", r.err)
	}
	txMustTag(`ROLLBACK`, "ROLLBACK")

	txMustTag(`BEGIN`, "BEGIN")
	txMustTag(`CREATE TABLE tx_doc (id INT) ENGINE = document`, "CREATE TABLE")
	txMustTag(`ALTER TABLE tx_doc ADD COLUMN IF NOT EXISTS c TEXT`, "ALTER TABLE")
	txMustTag(`ALTER TABLE tx_doc ADD COLUMN IF NOT EXISTS c TEXT`, "ALTER TABLE")
	if r := tc.simpleQuery(`ALTER TABLE tx_doc ADD COLUMN c TEXT`); r.err == nil || !strings.Contains(r.err.Error(), "duplicate column") {
		t.Fatalf("tx doc duplicate without IF NOT EXISTS: got err=%v, want duplicate column", r.err)
	}
	txMustTag(`ROLLBACK`, "ROLLBACK")
}
