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

	// 4. NULLS DISTINCT default on nullable single-column and composite UNIQUE.
	mustTag(`CREATE TABLE null_u (id SERIAL PRIMARY KEY, a INT, b INT, UNIQUE (a, b))`, "CREATE TABLE")
	mustTag(`INSERT INTO null_u (a, b) VALUES (1, NULL)`, "INSERT 0 1")
	mustTag(`INSERT INTO null_u (a, b) VALUES (1, NULL)`, "INSERT 0 1")
	mustTag(`INSERT INTO null_u (a, b) VALUES (NULL, NULL)`, "INSERT 0 1")
	mustTag(`INSERT INTO null_u (a, b) VALUES (NULL, NULL)`, "INSERT 0 1")
	mustTag(`INSERT INTO null_u (a, b) VALUES (1, 2)`, "INSERT 0 1")
	mustCode(`INSERT INTO null_u (a, b) VALUES (1, 2)`, SQLStateUniqueViolation)

	// 5. Unsupported ALTER TABLE ADD COLUMN ... UNIQUE and partitioned parent UNIQUE fail closed with 0A000.
	mustCode(`ALTER TABLE null_u ADD COLUMN email TEXT UNIQUE`, "0A000")
	mustCode(`CREATE TABLE part_u (id INT, email TEXT UNIQUE) PARTITION BY RANGE (id)`, "0A000")

	// 6. Direct DROP INDEX on constraint-backed index fails with 2BP01; DROP CONSTRAINT removes it.
	mustCode(`DROP INDEX "t_email_key"`, "2BP01")
	mustCode(`INSERT INTO "t" (email) VALUES ('a@example.com')`, SQLStateUniqueViolation)
	mustTag(`ALTER TABLE "t" DROP CONSTRAINT "t_email_key"`, "ALTER TABLE")
	mustTag(`INSERT INTO "t" (email) VALUES ('a@example.com')`, "INSERT 0 1")

	// 7. Primary key constraint name collision fails with 42P07.
	mustCode(`CREATE TABLE pk_collide (id SERIAL PRIMARY KEY, email TEXT, CONSTRAINT pk_collide_pkey UNIQUE (email))`, "42P07")

	// 8. Unquoted identifier folding in table-level UNIQUE.
	mustTag(`CREATE TABLE mixed (id SERIAL PRIMARY KEY, Email TEXT, UNIQUE(email))`, "CREATE TABLE")
	mustTag(`INSERT INTO mixed (Email) VALUES ('m@example.com')`, "INSERT 0 1")
	mustCode(`INSERT INTO mixed (Email) VALUES ('m@example.com')`, SQLStateUniqueViolation)

	// 9. UNIQUE/CHECK constraint name collision fails with 42710; ENGINE = document UNIQUE works.
	mustCode(`CREATE TABLE chk_collide (id SERIAL PRIMARY KEY, a INT, CONSTRAINT c_dup UNIQUE (a), CONSTRAINT c_dup CHECK (a > 0))`, "42710")
	mustTag(`CREATE TABLE doc_u (email TEXT UNIQUE) ENGINE = document`, "CREATE TABLE")
	mustTag(`INSERT INTO doc_u (email) VALUES ('d@example.com')`, "INSERT 0 1")
	mustCode(`INSERT INTO doc_u (email) VALUES ('d@example.com')`, SQLStateUniqueViolation)
	mustCode(`DROP INDEX "doc_u_email_key"`, "2BP01")
	mustTag(`ALTER TABLE doc_u DROP CONSTRAINT "doc_u_email_key"`, "ALTER TABLE")
	mustTag(`INSERT INTO doc_u (email) VALUES ('d@example.com')`, "INSERT 0 1")

	// 10. Explicit UNIQUE name colliding with existing relation returns 42P07.
	mustTag(`CREATE TABLE rel_owner (id INT PRIMARY KEY)`, "CREATE TABLE")
	mustCode(`CREATE TABLE rel_collide (id INT, email TEXT CONSTRAINT rel_owner_pkey UNIQUE)`, "42P07")
}
