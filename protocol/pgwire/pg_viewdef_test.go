package pgwire

import "testing"

func TestPGWireViewDefinition(t *testing.T) {
	cfg := Config{DefaultEngine: "row"}
	const byOID = "SELECT pg_get_viewdef(oid) FROM pg_catalog.pg_class WHERE relname = 'v' AND relkind = 'v'"
	env := startNativeTestServer(t, cfg)
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE VIEW v AS SELECT 1 AS n", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v'::text,true)", " SELECT 1 AS n;")
	mustScalarEq(t, c, byOID, " SELECT 1 AS n;")
	mustScalarEq(t, c, "SELECT pg_catalog.pg_get_viewdef('public.v'::text)", " SELECT 1 AS n;")
	mustExecOK(t, c, "CREATE VIEW ordered AS SELECT 1 AS n ORDER BY n", 'I')
	mustExecErrCode(t, c, "SELECT pg_get_viewdef('ordered')", "0A000", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef(99999)", "<NULL>")
	mustScalarEq(t, c, "SELECT pg_get_viewdef(NULL::text)", "<NULL>")
	mustExecErrCode(t, c, "SELECT pg_get_viewdef('no_such_view'::text)", "42P01", 'I')

	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "CREATE OR REPLACE VIEW v AS SELECT 4 AS n", 'T')
	mustScalarEq(t, c, byOID, " SELECT 4 AS n;")
	mustExecOK(t, c, "ROLLBACK", 'I')
	mustScalarEq(t, c, byOID, " SELECT 1 AS n;")
	mustExecOK(t, c, "DROP VIEW v", 'I')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT 2 AS n", 'I')
	mustScalarEq(t, c, byOID, " SELECT 2 AS n;")
}

func TestPGWireViewDefinitionTx(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{DefaultEngine: "row"}
	const read = "SELECT pg_get_viewdef('v'::text)"
	const byOID = "SELECT pg_get_viewdef(oid) FROM pg_class WHERE relname='v' AND relkind='v'"
	const want = " SELECT 3 AS n;"
	if !t.Run("commit", func(t *testing.T) {
		env := startNativeTestServerInDir(t, cfg, dir)
		c := dialPG(t, "tcp", env.addr, false)
		other := dialPG(t, "tcp", env.addr, false)
		defer c.close()
		defer other.close()
		mustExecOK(t, c, "BEGIN", 'T')
		mustExecOK(t, c, "CREATE VIEW v AS SELECT 3 AS n", 'T')
		mustScalarEq(t, c, read, want)
		mustScalarEq(t, c, byOID, want)
		mustExecErrCode(t, other, read, "42P01", 'I')
		mustExecOK(t, c, "ROLLBACK", 'I')
		mustExecErrCode(t, c, read, "42P01", 'I')
		mustExecOK(t, c, "BEGIN", 'T')
		mustExecOK(t, c, "CREATE VIEW v AS SELECT 3 AS n", 'T')
		mustExecOK(t, c, "COMMIT", 'I')
		mustScalarEq(t, other, read, want)
		mustExecOK(t, c, "BEGIN", 'T')
		mustExecOK(t, c, "SAVEPOINT s", 'T')
		mustExecOK(t, c, "DROP VIEW v", 'T')
		mustScalarEq(t, c, "SELECT count(*) FROM pg_class WHERE relname='v'", "0")
		mustScalarEq(t, other, read, want)
		mustExecOK(t, c, "ROLLBACK TO s", 'T')
		mustScalarEq(t, c, read, want)
		mustExecOK(t, c, "DROP VIEW v", 'T')
		mustExecOK(t, c, "ROLLBACK", 'I')
		mustScalarEq(t, c, byOID, want)
	}) {
		return
	}
	env := startNativeTestServerInDir(t, cfg, dir)
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustScalarEq(t, c, read, want)
	mustScalarEq(t, c, byOID, want)
}

func TestPGWireViewDefinitionPG17(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	for _, q := range []string{
		"CREATE SCHEMA def1",
		"CREATE SCHEMA def2",
		"SET search_path=def1,def2,public",
		"CREATE TABLE src(id integer PRIMARY KEY, label text)",
		"CREATE VIEW def1.v AS SELECT 1 AS n",
		"CREATE VIEW def2.v AS SELECT 'test' AS label",
		"CREATE VIEW w AS SELECT id, label AS name FROM src WHERE id > 2",
		"CREATE VIEW vc AS SELECT 5",
		"CREATE VIEW x AS SELECT * FROM def1.src",
	} {
		mustExecOK(t, c, q, 'I')
	}
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", " SELECT 1 AS n;")
	mustScalarEq(t, c, "SELECT pg_get_viewdef('def2.v', true)", " SELECT 'test'::text AS label;")
	mustScalarEq(t, c, "SELECT pg_get_viewdef('vc')", ` SELECT 5 AS "?column?";`)
	mustScalarEq(t, c, "SELECT pg_get_viewdef('src')", "<NULL>")
	mustScalarEq(t, c, "SELECT pg_get_viewdef('x')", " SELECT id,\n    label\n   FROM src;")
	mustScalarEq(t, c, "SELECT pg_get_viewdef('w')", " SELECT id,\n    label AS name\n   FROM src\n  WHERE (id > 2);")
	mustExecOK(t, c, "SET search_path=def2,public", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('def1.w', true)", " SELECT id,\n    label AS name\n   FROM def1.src\n  WHERE id > 2;")
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", " SELECT 'test'::text AS label;")
	mustExecErrCode(t, c, "SELECT pg_get_viewdef('v'::text,80)", "42883", 'I')
}

func TestPGWireViewDefinitionStagedStar(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "CREATE TABLE src (id integer PRIMARY KEY, label text)", 'T')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT * FROM src", 'T')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", " SELECT id,\n    label\n   FROM src;")
	mustExecOK(t, c, "ROLLBACK", 'I')
	mustExecErrCode(t, c, "SELECT pg_get_viewdef('v')", "42P01", 'I')
}

func TestPGWireViewDefinitionKeywords(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, `CREATE TABLE src (id integer PRIMARY KEY, "case" text, "end" text, "when" text)`, 'I')
	mustExecOK(t, c, `CREATE VIEW v AS SELECT "case", "end", "when" FROM src`, 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", " SELECT \"case\",\n    \"end\",\n    \"when\"\n   FROM src;")
}

func TestPGWireViewDefinitionSignature(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecErrCode(t, c, "SELECT pg_get_viewdef(NULL::text,80)", "42883", 'I')
	mustExecErrCode(t, c, "SELECT pg_get_viewdef(NULL::text,NULL::integer)", "42883", 'I')
	mustExecErrCode(t, c, "SELECT pg_get_viewdef(NULL::boolean)", "42883", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef(NULL::text,false)", "<NULL>")
	mustScalarEq(t, c, "SELECT pg_get_viewdef(NULL::oid,80)", "<NULL>")
}

func TestPGWireViewDefinitionNames(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, `CREATE VIEW "a.b" AS SELECT 1 AS n`, 'I')
	mustScalarEq(t, c, `SELECT pg_get_viewdef('"a.b"')`, " SELECT 1 AS n;")
	mustScalarEq(t, c, `SELECT pg_get_viewdef('public."a.b"')`, " SELECT 1 AS n;")
	mustExecOK(t, c, "CREATE TABLE items (id integer PRIMARY KEY, payload text)", 'I')
	mustExecOK(t, c, "CREATE VIEW good AS SELECT items.id FROM items", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('good')", " SELECT id\n   FROM items;")
	mustExecOK(t, c, "CREATE VIEW nested AS SELECT payload.x FROM items", 'I')
	mustExecErrCode(t, c, "SELECT pg_get_viewdef('nested')", "0A000", 'I')
}

func TestPGWireViewDefinitionTableVisibility(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	const q = "SELECT pg_get_viewdef('src')"
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "CREATE TABLE src(id integer PRIMARY KEY)", 'T')
	mustScalarEq(t, c, q, "<NULL>")
	mustExecOK(t, c, "COMMIT", 'I')
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "DROP TABLE src", 'T')
	mustExecErrCode(t, c, q, "42P01", 'E')
	mustExecOK(t, c, "ROLLBACK", 'I')
	mustScalarEq(t, c, q, "<NULL>")
}

func TestPGWireViewDefinitionConcurrentNames(t *testing.T) {
	const table = "CREATE TABLE v(id integer PRIMARY KEY)"
	const view = "CREATE VIEW v AS SELECT 1 AS n"
	for _, tc := range []struct{ first, second, want string }{
		{view, table, "<NULL>"}, {table, view, " SELECT 1 AS n;"},
	} {
		t.Run(tc.first, func(t *testing.T) {
			env := startNativeTestServer(t, Config{DefaultEngine: "row"})
			a := dialPG(t, "tcp", env.addr, false)
			b := dialPG(t, "tcp", env.addr, false)
			defer a.close()
			defer b.close()
			mustExecOK(t, b, "CREATE VIEW seed AS SELECT 0 AS n", 'I')
			mustExecOK(t, a, "BEGIN", 'T')
			mustExecOK(t, a, tc.first, 'T')
			mustExecOK(t, b, tc.second, 'I')
			mustExecErrCode(t, a, "COMMIT", "42P07", 'I')
			mustScalarEq(t, b, "SELECT count(*) FROM pg_class WHERE relname='v'", "1")
			mustScalarEq(t, a, "SELECT pg_get_viewdef('v')", tc.want)
		})
	}
}

func TestPGWireViewDefinitionStoredIdentity(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE TABLE src (id integer PRIMARY KEY)", 'I')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT * FROM src", 'I')
	r := mustExecOK(t, c, "SELECT oid FROM pg_class WHERE relname='v'", 'I')
	if len(r.rows) != 1 || len(r.rows[0]) != 1 {
		t.Fatalf("oid lookup: %v", r.rows)
	}
	oid := string(r.rows[0][0])
	const sql = " SELECT id\n   FROM src;"
	t.Run("regclass", func(t *testing.T) {
		mustScalarEq(t, c, "SELECT pg_get_viewdef('"+oid+"'::regclass)", sql)
		mustScalarEq(t, c, "SELECT pg_get_viewdef("+oid+"::regclass)", sql)
	})
	t.Run("star", func(t *testing.T) {
		mustExecOK(t, c, "ALTER TABLE src ADD COLUMN label text", 'I')
		mustExecOK(t, c, "CREATE VIEW v2 AS SELECT * FROM src", 'I')
		mustScalarEq(t, c, "SELECT pg_get_viewdef('v2')", " SELECT id,\n    label\n   FROM src;")
		mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", sql)
		// TreeDB's extended view executor includes the synthetic _id,
		// unlike PostgreSQL's deparsed list of declared columns.
		mustExecOK(t, c, "INSERT INTO src(id,label) VALUES (42,'ok')", 'I')
		for _, tc := range []struct {
			name  string
			width int
		}{{"v", 2}, {"v2", 3}} {
			r := mustExecOK(t, c, "SELECT * FROM "+tc.name, 'I')
			if len(r.rows) != 1 || len(r.rows[0]) != tc.width || string(r.rows[0][1]) != "42" {
				t.Fatalf("view %s rows = %v, want id 42 and width %d", tc.name, r.rows, tc.width)
			}
			mustScalarEq(t, c, "SELECT relnatts FROM pg_class WHERE relname='"+tc.name+"'", string(rune('0'+tc.width)))
		}
	})
	mustExecOK(t, c, "CREATE OR REPLACE VIEW v AS SELECT id FROM src", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef("+oid+")", sql)
	mustExecOK(t, c, "DROP VIEW v", 'I')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT 1 AS n", 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef("+oid+")", "<NULL>")
}

func TestPGWireViewDefinitionCatalogExpressions(t *testing.T) {
	for _, stmt := range []string{
		"VALUES (pg_get_viewdef('v'))",
		"SELECT pg_get_viewdef('v','true')",
		"SELECT pg_get_viewdef('v') FROM src a JOIN src b ON a.id=b.id AND pg_get_viewdef('v') IS NOT NULL",
		"INSERT INTO dst VALUES(1,pg_get_viewdef('v'))",
		"SELECT pg_get_viewdef('v') FROM src",
		"INSERT INTO dst SELECT id,pg_get_viewdef('v') FROM src",
	} {
		t.Run(stmt, func(t *testing.T) {
			env := startNativeTestServer(t, Config{DefaultEngine: "row"})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()
			for _, q := range []string{"CREATE TABLE src (id integer PRIMARY KEY)", "INSERT INTO src VALUES(1)", "CREATE TABLE dst(id integer PRIMARY KEY,label text)", "CREATE VIEW v AS SELECT id FROM src"} {
				mustExecOK(t, c, q, 'I')
			}
			const sql = " SELECT id\n   FROM src;"
			for _, state := range []byte{'I', 'T'} {
				if state == 'T' {
					mustExecOK(t, c, "BEGIN", 'T')
				}
				if stmt[:6] == "INSERT" {
					mustExecOK(t, c, stmt, state)
					mustScalarEq(t, c, "SELECT label FROM dst", sql)
					mustExecOK(t, c, "DELETE FROM dst WHERE id=1", state)
				} else {
					mustScalarEq(t, c, stmt, sql)
				}
				if state == 'T' {
					mustExecOK(t, c, "ROLLBACK", 'I')
				}
			}
		})
	}
}

func TestPGWireViewDefinitionStagedSchema(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE SCHEMA ten", 'I')
	mustExecOK(t, c, "SET search_path TO ten,public", 'I')
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "CREATE TABLE src(id integer PRIMARY KEY)", 'T')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT * FROM src", 'T')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", " SELECT id\n   FROM src;")
	mustScalarEq(t, c, "SELECT COUNT(*) FROM pg_class WHERE relname='src'", "1")
	mustExecOK(t, c, "ROLLBACK", 'I')
}

func TestPGWireViewDefinitionSwap(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE TABLE src(id integer PRIMARY KEY)", 'I')
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "SAVEPOINT s", 'T')
	for i := 0; i < 2; i++ {
		mustExecOK(t, c, "DROP TABLE src", 'T')
		mustExecOK(t, c, "CREATE VIEW src AS SELECT 1 AS n", 'T')
		mustScalarEq(t, c, "SELECT COUNT(*) FROM pg_class WHERE relname='src'", "1")
		mustScalarEq(t, c, "SELECT relkind FROM pg_class WHERE relname='src'", "v")
		if i == 0 {
			mustExecOK(t, c, "ROLLBACK TO s", 'T')
			mustScalarEq(t, c, "SELECT relkind FROM pg_class WHERE relname='src'", "r")
		}
	}
	mustExecErrCode(t, c, "COMMIT", "0A000", 'I')
	mustScalarEq(t, c, "SELECT relkind FROM pg_class WHERE relname='src'", "r")
}

func TestPGWireViewDefinitionQuotedSource(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, `CREATE TABLE "a.b"(id integer PRIMARY KEY)`, 'I')
	mustExecOK(t, c, `CREATE VIEW v AS SELECT id FROM "a.b"`, 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('v')", " SELECT id\n   FROM \"a.b\";")
	mustExecOK(t, c, `CREATE VIEW w AS SELECT id FROM "a.b" WHERE id=NULL`, 'I')
	mustScalarEq(t, c, "SELECT pg_get_viewdef('w')", " SELECT id\n   FROM \"a.b\"\n  WHERE (id = NULL);")
	mustExecErrCode(t, c, "SELECT pg_get_viewdef('v','bogus')", "22P02", 'I')
}

func TestPGWireViewDefinitionStagedTypes(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	check := func(name, field, oid, typ string) {
		t.Helper()
		mustScalarEq(t, c, "SELECT a.atttypid FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid WHERE c.relname='"+name+"' AND a.attname='"+field+"'", oid)
		mustScalarEq(t, c, "SELECT data_type FROM information_schema.columns WHERE table_name='"+name+"' AND column_name='"+field+"'", typ)
	}
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "CREATE TABLE src(id integer PRIMARY KEY)", 'T')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT id FROM src", 'T')
	check("v", "id", "23", "integer")
	mustExecOK(t, c, "COMMIT", 'I')
	check("v", "id", "23", "integer")
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "ALTER TABLE src ADD COLUMN extra bigint", 'T')
	mustExecOK(t, c, "CREATE VIEW altered AS SELECT extra FROM src", 'T')
	check("altered", "extra", "20", "bigint")
	mustExecOK(t, c, "ROLLBACK", 'I')
	mustScalarEq(t, c, "SELECT count(*) FROM information_schema.columns WHERE table_name='altered'", "0")
	check("v", "id", "23", "integer")
}

func TestPGWireViewDefinitionBinding(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	for _, sql := range []string{
		"CREATE TABLE src(id integer PRIMARY KEY)",
		"INSERT INTO src VALUES (11)",
		"CREATE VIEW v AS SELECT * FROM src",
		"CREATE VIEW nested AS SELECT * FROM v",
		"ALTER TABLE src ADD COLUMN label text",
	} {
		mustExecOK(t, c, sql, 'I')
	}
	t.Run("locking", func(t *testing.T) {
		mustExecOK(t, c, "BEGIN", 'T')
		defer mustExecOK(t, c, "ROLLBACK", 'I')
		mustExecErrCode(t, c, "SELECT pg_get_viewdef('v') FROM src FOR UPDATE", "0A000", 'E')
	})
	t.Run("wildcard", func(t *testing.T) {
		mustExecErrCode(t, c, "CREATE VIEW bad AS SELECT typo.* FROM src", "42P01", 'I')
		mustExecErrCode(t, c, "CREATE VIEW bad AS SELECT src.* FROM src AS s", "42P01", 'I')
		mustExecOK(t, c, "CREATE VIEW good AS SELECT s.* FROM src AS s", 'I')
	})
	for _, v := range []string{"v", "nested"} {
		t.Run(v, func(t *testing.T) {
			mustExecErrCode(t, c, "UPDATE "+v+" SET label='changed'", "55000", 'I')
			mustExecErrCode(t, c, "INSERT INTO "+v+"(id,label) VALUES (21,'new')", "55000", 'I')
			mustScalarEq(t, c, "SELECT count(*) FROM src", "1")
			mustScalarEq(t, c, "SELECT label FROM src WHERE id=11", "<NULL>")
		})
	}
	t.Run("public", func(t *testing.T) {
		mustExecOK(t, c, "CREATE SCHEMA ten", 'I')
		mustExecOK(t, c, "SET search_path TO ten,public", 'I')
		mustExecOK(t, c, "CREATE VIEW early AS SELECT id FROM src", 'I')
		mustExecOK(t, c, "CREATE TABLE ten.src(other integer PRIMARY KEY)", 'I')
		mustScalarEq(t, c, "SELECT id FROM early", "11")
		mustExecOK(t, c, "CREATE VIEW explicit_src AS SELECT * FROM public.src", 'I')
		mustScalarEq(t, c, "SELECT pg_get_viewdef('explicit_src')", " SELECT id,\n    label\n   FROM public.src;")
		mustScalarEq(t, c, "SELECT id FROM explicit_src", "11")
		mustExecOK(t, c, "INSERT INTO explicit_src(id) VALUES (12)", 'I')
		mustExecOK(t, c, "SET search_path TO public", 'I')
		mustScalarEq(t, c, "SELECT count(*) FROM src", "2")
		mustExecOK(t, c, "INSERT INTO nested VALUES (13)", 'I')
		mustScalarEq(t, c, "SELECT id FROM src WHERE id=13", "13")
	})
}

func TestPGWireViewDefinitionConcurrentBootstrap(t *testing.T) {
	for _, name := range []string{"x", "y"} {
		t.Run(name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{DefaultEngine: "row"})
			a := dialPG(t, "tcp", env.addr, false)
			b := dialPG(t, "tcp", env.addr, false)
			defer a.close()
			defer b.close()
			mustExecOK(t, a, "BEGIN", 'T')
			mustExecOK(t, a, "CREATE VIEW x AS SELECT 1 AS n", 'T')
			mustScalarEq(t, b, "SELECT count(*) FROM pg_class WHERE relname='x'", "0")
			mustExecOK(t, b, "CREATE VIEW "+name+" AS SELECT 2 AS n", 'I')
			if name == "x" {
				if r := a.simpleQuery("COMMIT"); r.err == nil || r.state != 'I' {
					t.Fatalf("conflicting commit %+v", r)
				}
			} else {
				mustExecOK(t, a, "COMMIT", 'I')
				mustScalarEq(t, b, "SELECT pg_get_viewdef('x')", " SELECT 1 AS n;")
			}
			mustScalarEq(t, a, "SELECT pg_get_viewdef('"+name+"')", " SELECT 2 AS n;")
		})
	}
}

func TestPGWireViewDefinitionAlterType(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE TABLE src(id integer PRIMARY KEY, n integer)", 'I')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT n FROM src", 'I')
	check := func(oid, typ string) {
		t.Helper()
		for _, name := range []string{"src", "v"} {
			mustScalarEq(t, c, "SELECT a.atttypid FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid WHERE c.relname='"+name+"' AND a.attname='n'", oid)
			mustScalarEq(t, c, "SELECT data_type FROM information_schema.columns WHERE table_name='"+name+"' AND column_name='n'", typ)
		}
	}
	check("23", "integer")
	mustExecOK(t, c, "ALTER TABLE src ALTER COLUMN n TYPE bigint", 'I')
	check("20", "bigint")
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "ALTER TABLE src ALTER COLUMN n TYPE smallint", 'T')
	check("21", "smallint")
	mustExecOK(t, c, "ROLLBACK", 'I')
	check("20", "bigint")
}

func TestPGWireViewDefinitionDMLPredicates(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	mustExecOK(t, c, "CREATE TABLE src(id integer PRIMARY KEY, label text)", 'I')
	mustExecOK(t, c, "INSERT INTO src VALUES (1,'v'), (2,'v')", 'I')
	mustExecOK(t, c, "BEGIN", 'T')
	mustExecOK(t, c, "CREATE VIEW v AS SELECT 1 AS n", 'T')
	mustExecOK(t, c, "UPDATE src SET label='x' WHERE pg_get_viewdef(label) IS NOT NULL AND id=1", 'T')
	mustScalarEq(t, c, "SELECT label FROM src WHERE id=1", "x")
	mustExecOK(t, c, "DELETE FROM src WHERE pg_catalog.pg_get_viewdef('v') IS NOT NULL AND id=2", 'T')
	mustScalarEq(t, c, "SELECT count(*) FROM src", "1")
	mustExecOK(t, c, "ROLLBACK", 'I')
	mustScalarEq(t, c, "SELECT count(*) FROM src WHERE label='v'", "2")
}
