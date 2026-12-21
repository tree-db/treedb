package pgwire

import "testing"

func TestPGWire_CreateTableUniqueConstraints(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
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

	// 1. Luxo migrations table with inline column UNIQUE.
	mustTag(`CREATE TABLE IF NOT EXISTS public._migrations (id SERIAL PRIMARY KEY, name TEXT NOT NULL UNIQUE, checksum TEXT, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`, "CREATE TABLE")
	mustTag(`INSERT INTO public._migrations (name, checksum) VALUES ('001_init', 'abc')`, "INSERT 0 1")
	mustCode(`INSERT INTO public._migrations (name, checksum) VALUES ('001_init', 'def')`, SQLStateUniqueViolation)

	// 2. Named table-level UNIQUE constraint.
	mustTag(`CREATE TABLE "t" (id SERIAL PRIMARY KEY, email TEXT NOT NULL, CONSTRAINT "t_email_key" UNIQUE ("email"))`, "CREATE TABLE")
	mustTag(`INSERT INTO "t" (email) VALUES ('a@example.com')`, "INSERT 0 1")
	mustCode(`INSERT INTO "t" (email) VALUES ('a@example.com')`, SQLStateUniqueViolation)

	// 3. Multi-column UNIQUE constraint.
	mustTag(`CREATE TABLE multi_u (id SERIAL PRIMARY KEY, a TEXT NOT NULL, b INT NOT NULL, UNIQUE (a, b))`, "CREATE TABLE")
	mustTag(`INSERT INTO multi_u (a, b) VALUES ('x', 1)`, "INSERT 0 1")
	mustTag(`INSERT INTO multi_u (a, b) VALUES ('x', 2)`, "INSERT 0 1")
	mustCode(`INSERT INTO multi_u (a, b) VALUES ('x', 1)`, SQLStateUniqueViolation)
}
