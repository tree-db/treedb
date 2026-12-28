package sql_test

import (
	"context"
	stdsql "database/sql"
	"strings"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	tdbsql "treedb.dev/sql"
)

func TestPGIndexDef_CatalogAndArgs(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	stmts := []string{
		`CREATE TABLE items (id BIGINT PRIMARY KEY, sku TEXT, tenant_id BIGINT, code TEXT)`,
		`CREATE INDEX idx_items_sku ON items (sku)`,
		`CREATE UNIQUE INDEX idx_items_tenant_code ON items (tenant_id, code)`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	lookupIndexOID := func(name string) int64 {
		t.Helper()
		var oid int64
		err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = $1 AND relkind = 'i'`, name).Scan(&oid)
		if err != nil {
			t.Fatalf("lookup index oid for %q: %v", name, err)
		}
		return oid
	}

	pkOID := lookupIndexOID("items_pkey")
	skuOID := lookupIndexOID("idx_items_sku")
	compOID := lookupIndexOID("idx_items_tenant_code")

	t.Run("primary_key_index", func(t *testing.T) {
		var got string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1)`, pkOID).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef(pk): %v", err)
		}
		want := "CREATE UNIQUE INDEX items_pkey ON public.items USING btree (id)"
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if err := db.QueryRow(`SELECT pg_catalog.pg_get_indexdef($1, 0, false)`, pkOID).Scan(&got); err != nil {
			t.Fatalf("pg_catalog.pg_get_indexdef(pk, 0, false): %v", err)
		}
		if got != want {
			t.Fatalf("qualified got %q, want %q", got, want)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, pkOID).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef(pk, 1, false): %v", err)
		}
		if got != "id" {
			t.Fatalf("pk col 1 got %q, want %q", got, "id")
		}
	})

	t.Run("single_column_secondary_index", func(t *testing.T) {
		var got string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1)`, skuOID).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef(sku): %v", err)
		}
		want := "CREATE INDEX idx_items_sku ON public.items USING btree (sku)"
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, true)`, skuOID).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef(sku, 1, true): %v", err)
		}
		if got != "sku" {
			t.Fatalf("sku col 1 got %q, want %q", got, "sku")
		}
	})

	t.Run("composite_unique_index_and_column_no", func(t *testing.T) {
		var got string
		if err := db.QueryRow(`SELECT pg_catalog.pg_get_indexdef($1, 0, false)`, compOID).Scan(&got); err != nil {
			t.Fatalf("pg_catalog.pg_get_indexdef(comp, 0, false): %v", err)
		}
		want := "CREATE UNIQUE INDEX idx_items_tenant_code ON public.items USING btree (tenant_id, code)"
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, compOID).Scan(&got); err != nil {
			t.Fatalf("col 1: %v", err)
		}
		if got != "tenant_id" {
			t.Fatalf("col 1 got %q, want %q", got, "tenant_id")
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 2, false)`, compOID).Scan(&got); err != nil {
			t.Fatalf("col 2: %v", err)
		}
		if got != "code" {
			t.Fatalf("col 2 got %q, want %q", got, "code")
		}
		var ns stdsql.NullString
		for _, colNo := range []int64{-1, 3, 99} {
			if err := db.QueryRow(`SELECT pg_get_indexdef($1, $2, false)`, compOID, colNo).Scan(&ns); err != nil {
				t.Fatalf("col %d: %v", colNo, err)
			}
			if ns.Valid {
				t.Fatalf("col %d got %q, want NULL", colNo, ns.String)
			}
		}
	})

	t.Run("join_from_pg_class", func(t *testing.T) {
		rows, err := db.Query(`
			SELECT c.relname, pg_catalog.pg_get_indexdef(c.oid, 0, false)
			FROM pg_catalog.pg_class c
			WHERE c.relkind = 'i'
			ORDER BY c.relname
		`)
		if err != nil {
			t.Fatalf("query pg_class: %v", err)
		}
		defer rows.Close()
		defs := map[string]string{}
		for rows.Next() {
			var name, def string
			if err := rows.Scan(&name, &def); err != nil {
				t.Fatalf("scan: %v", err)
			}
			defs[name] = def
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		want := map[string]string{
			"idx_items_sku":         "CREATE INDEX idx_items_sku ON public.items USING btree (sku)",
			"idx_items_tenant_code": "CREATE UNIQUE INDEX idx_items_tenant_code ON public.items USING btree (tenant_id, code)",
			"items_pkey":            "CREATE UNIQUE INDEX items_pkey ON public.items USING btree (id)",
		}
		if len(defs) != len(want) {
			t.Fatalf("got %v, want %v", defs, want)
		}
		for k, w := range want {
			if defs[k] != w {
				t.Fatalf("%s: got %q, want %q", k, defs[k], w)
			}
		}
	})

	t.Run("unknown_oid_and_null_args", func(t *testing.T) {
		var ns stdsql.NullString
		queries := []string{
			`SELECT pg_get_indexdef(999999999)`,
			`SELECT pg_catalog.pg_get_indexdef(999999999, 0, false)`,
			`SELECT pg_get_indexdef(NULL)`,
			`SELECT pg_get_indexdef(NULL, 0, false)`,
			`SELECT pg_get_indexdef(16384, NULL, false)`,
			`SELECT pg_get_indexdef(16384, 0, NULL)`,
		}
		for _, q := range queries {
			if err := db.QueryRow(q).Scan(&ns); err != nil {
				t.Fatalf("%s: unexpected err: %v", q, err)
			}
			if ns.Valid {
				t.Fatalf("%s: got %q, want NULL", q, ns.String)
			}
		}
	})

	t.Run("arity_and_type_errors", func(t *testing.T) {
		badQueries := []string{
			`SELECT pg_get_indexdef()`,
			`SELECT pg_get_indexdef(1, 0)`,
			`SELECT pg_get_indexdef(1, 0, false, 1)`,
			`SELECT pg_catalog.pg_get_indexdef(1, 0)`,
			`SELECT pg_get_indexdef('not_an_oid')`,
			`SELECT pg_get_indexdef(1, 'not_an_int', false)`,
			`SELECT pg_get_indexdef(1, 0, 'not_a_bool')`,
		}
		for _, q := range badQueries {
			var ns stdsql.NullString
			if err := db.QueryRow(q).Scan(&ns); err == nil {
				t.Fatalf("%s: expected error, got (%+v, nil)", q, ns)
			}
		}
	})
}

func TestPGIndexDef_QuotesIdentifiers(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE TABLE "order" (id BIGINT PRIMARY KEY, "MixedCol" TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX "idx_Order_Mixed" ON "order" ("MixedCol")`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	var oid int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_Order_Mixed' AND relkind = 'i'`).Scan(&oid); err != nil {
		t.Fatalf("lookup oid: %v", err)
	}
	var got string
	if err := db.QueryRow(`SELECT pg_get_indexdef($1)`, oid).Scan(&got); err != nil {
		t.Fatalf("pg_get_indexdef: %v", err)
	}
	want := `CREATE INDEX "idx_Order_Mixed" ON public."order" USING btree ("MixedCol")`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestPGIndexDef_PartialDescTextAndVector(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	stmts := []string{
		`CREATE TABLE products (id BIGINT PRIMARY KEY, email TEXT, active BOOLEAN, category TEXT, price BIGINT, body TEXT)`,
		`CREATE UNIQUE INDEX idx_products_active_email ON products (email) WHERE active = true`,
		`CREATE INDEX idx_products_cat_price ON products (category ASC, price DESC)`,
		`CREATE TEXT INDEX idx_products_body ON products (body) WITH (analyzer = 'simple')`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	lookupIndexOID := func(name string) int64 {
		t.Helper()
		var oid int64
		err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = $1 AND relkind = 'i'`, name).Scan(&oid)
		if err != nil {
			t.Fatalf("lookup index oid for %q: %v", name, err)
		}
		return oid
	}

	t.Run("partial_unique_index", func(t *testing.T) {
		oid := lookupIndexOID("idx_products_active_email")
		var got string
		if err := db.QueryRow(`SELECT pg_catalog.pg_get_indexdef($1, 0, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE UNIQUE INDEX idx_products_active_email ON public.products USING btree (email) WHERE active = true`
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})

	t.Run("descending_composite_index", func(t *testing.T) {
		oid := lookupIndexOID("idx_products_cat_price")
		var got string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE INDEX idx_products_cat_price ON public.products USING btree (category, price DESC)`
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 2, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("col 2: %v", err)
		}
		if got != "price" {
			t.Fatalf("col 2 got %q, want %q", got, "price")
		}
	})

	t.Run("text_index", func(t *testing.T) {
		oid := lookupIndexOID("idx_products_body")
		var got string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE TEXT INDEX idx_products_body ON public.products (body) WITH (analyzer = 'simple')`
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("col 1: %v", err)
		}
		if got != "body" {
			t.Fatalf("col 1 got %q, want %q", got, "body")
		}
	})

	t.Run("vector_index", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		vecDB := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = vecDB.Close() })

		if _, err := vecDB.Exec(`CREATE TABLE vecs ENGINE = document WITH (document_format = 'json')`); err != nil {
			t.Fatalf("CREATE TABLE vecs: %v", err)
		}
		if _, err := vecDB.Exec(`CREATE VECTOR INDEX idx_products_emb ON vecs (emb) WITH (dimensions = 4, metric = 'cosine')`); err != nil {
			t.Fatalf("CREATE VECTOR INDEX: %v", err)
		}

		var oid int64
		if err := vecDB.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_products_emb' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup vector index oid: %v", err)
		}
		var got string
		if err := vecDB.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE VECTOR INDEX idx_products_emb ON public.vecs (emb) WITH (dimensions = 4, metric = 'cosine', strategy = 'column_graph', m = 16, ef_construction = 128, ef_search = 64)`
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if err := vecDB.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("col 1: %v", err)
		}
		if got != "emb" {
			t.Fatalf("col 1 got %q, want %q", got, "emb")
		}
	})

	t.Run("non_default_index_options", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		optDB := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = optDB.Close() })

		ddl := []string{
			`CREATE TABLE docs ENGINE = document WITH (document_format = 'json')`,
			`CREATE UNIQUE INDEX idx_docs_tags ON docs (tags) WITH (multi_key = true, value_type = 'string')`,
			`CREATE INDEX idx_docs_sparse ON docs (opt_field) WITH (sparse = true)`,
			`CREATE INDEX idx_docs_ttl ON docs (expires_at) WITH (expire_after_seconds = 3600, value_type = 'int64')`,
			`CREATE TEXT INDEX idx_docs_fts ON docs (body) WITH (analyzer = 'code', store_positions = true, store_offsets = true, max_token_bytes = 64)`,
			`CREATE VECTOR INDEX idx_docs_vec ON docs (emb) WITH (dimensions = 4, metric = 'l2', strategy = 'column_graph', quantization = ('sq8', 'fp16', 'bf16'))`,
		}
		for _, stmt := range ddl {
			if _, err := optDB.Exec(stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}

		cases := []struct {
			name string
			want string
		}{
			{
				name: "idx_docs_tags",
				want: `CREATE UNIQUE INDEX idx_docs_tags ON public.docs USING btree (tags) WITH (value_type = 'string', multi_key = true)`,
			},
			{
				name: "idx_docs_sparse",
				want: `CREATE INDEX idx_docs_sparse ON public.docs USING btree (opt_field) WITH (sparse = true)`,
			},
			{
				name: "idx_docs_ttl",
				want: `CREATE INDEX idx_docs_ttl ON public.docs USING btree (expires_at) WITH (value_type = 'int64', expire_after_seconds = 3600)`,
			},
			{
				name: "idx_docs_fts",
				want: `CREATE TEXT INDEX idx_docs_fts ON public.docs (body) WITH (analyzer = 'code', store_positions = true, store_offsets = true, max_token_bytes = 64)`,
			},
			{
				name: "idx_docs_vec",
				want: `CREATE VECTOR INDEX idx_docs_vec ON public.docs (emb) WITH (dimensions = 4, metric = 'l2', strategy = 'column_graph', m = 16, ef_construction = 128, ef_search = 64, quantization = ('scalar_u8', 'float16', 'bfloat16'))`,
			},
		}
		for _, tc := range cases {
			var oid int64
			if err := optDB.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = $1 AND relkind = 'i'`, tc.name).Scan(&oid); err != nil {
				t.Fatalf("lookup %s oid: %v", tc.name, err)
			}
			var got string
			if err := optDB.QueryRow(`SELECT pg_catalog.pg_get_indexdef($1, 0, false)`, oid).Scan(&got); err != nil {
				t.Fatalf("pg_get_indexdef(%s): %v", tc.name, err)
			}
			if got != tc.want {
				t.Fatalf("%s: got %q, want %q", tc.name, got, tc.want)
			}
		}
	})
}

func TestPGIndexDef_InTransactionTableScan(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT PRIMARY KEY, sku TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_items_sku ON items (sku)`); err != nil {
		t.Fatalf("CREATE INDEX idx_items_sku: %v", err)
	}
	var skuOID int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_items_sku' AND relkind = 'i'`).Scan(&skuOID); err != nil {
		t.Fatalf("lookup idx_items_sku oid: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE oid_refs (id BIGINT PRIMARY KEY, idx_oid BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE oid_refs: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO oid_refs (id, idx_oid) VALUES (1, $1)`, skuOID); err != nil {
		t.Fatalf("INSERT oid_refs: %v", err)
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	var got string
	if err := tx.QueryRow(`SELECT pg_catalog.pg_get_indexdef(idx_oid, 0, false) FROM oid_refs WHERE id = 1`).Scan(&got); err != nil {
		t.Fatalf("tx SELECT pg_get_indexdef: %v", err)
	}
	want := `CREATE INDEX idx_items_sku ON public.items USING btree (sku)`
	if got != want {
		t.Fatalf("tx got %q, want %q", got, want)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestPGIndexDef_PartialExistsFailsClosed(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	t.Cleanup(cleanup)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "events",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(collections.IndexDefinition{
		Name:      "idx_events_exists",
		Field:     "payload",
		ValueType: collections.IndexValueBSONOrderedV2,
		Components: []collections.IndexComponent{
			{Field: "payload", Direction: collections.IndexDirectionAscending},
		},
		PartialFilter: &collections.IndexPartialFilter{
			Conditions: []collections.IndexPartialCondition{
				{Field: "payload", Op: collections.IndexPartialOpExists, Value: true},
			},
		},
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	var oid int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_events_exists' AND relkind = 'i'`).Scan(&oid); err != nil {
		t.Fatalf("lookup oid: %v", err)
	}
	var got string
	err = db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
	if err == nil || !strings.Contains(err.Error(), "exists") {
		t.Fatalf("expected unsupported exists error, got (%q, %v)", got, err)
	}
	if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
		t.Fatalf("col 1: %v", err)
	}
	if got != "payload" {
		t.Fatalf("col 1 got %q, want %q", got, "payload")
	}
}

func TestPGIndexDef_WeightedTextIndexFailsClosed(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	t.Cleanup(cleanup)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "articles",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("articles")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name: "idx_articles_weighted",
		Fields: []collections.TextIndexField{
			{Field: "title", Weight: 2.5},
			{Field: "body", Weight: 1.0},
		},
		Analyzer: collections.TextAnalyzerSimple,
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	var oid int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_articles_weighted' AND relkind = 'i'`).Scan(&oid); err != nil {
		t.Fatalf("lookup oid: %v", err)
	}
	var got string
	err = db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
	if err == nil || !strings.Contains(err.Error(), "weights") {
		t.Fatalf("expected unsupported weights error, got (%q, %v)", got, err)
	}
	if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
		t.Fatalf("col 1: %v", err)
	}
	if got != "title" {
		t.Fatalf("col 1 got %q, want %q", got, "title")
	}
}

func TestPGIndexDef_RoundTripCreateIndex(t *testing.T) {
	db := openPGCatalogFuncsTestDB(t)

	if _, err := db.Exec(`CREATE TABLE rt_items (id BIGINT PRIMARY KEY, category TEXT, price BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_rt_cat_price ON rt_items (category ASC, price DESC)`); err != nil {
		t.Fatalf("CREATE INDEX: %v", err)
	}

	var oid int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_rt_cat_price' AND relkind = 'i'`).Scan(&oid); err != nil {
		t.Fatalf("lookup oid: %v", err)
	}
	var ddl string
	if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
		t.Fatalf("pg_get_indexdef: %v", err)
	}
	if _, err := db.Exec(`DROP INDEX idx_rt_cat_price`); err != nil {
		t.Fatalf("DROP INDEX: %v", err)
	}
	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("re-exec returned DDL %q: %v", ddl, err)
	}
	var oid2 int64
	if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_rt_cat_price' AND relkind = 'i'`).Scan(&oid2); err != nil {
		t.Fatalf("lookup recreated oid: %v", err)
	}
	var ddl2 string
	if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid2).Scan(&ddl2); err != nil {
		t.Fatalf("pg_get_indexdef after round-trip: %v", err)
	}
	if ddl2 != ddl {
		t.Fatalf("round-trip mismatch:\ngot:  %q\nwant: %q", ddl2, ddl)
	}
}

func TestPGIndexDef_PartialInequalityAndDottedFieldPath(t *testing.T) {
	t.Run("sql_ne_round_trip_no_duplicate_not_null", func(t *testing.T) {
		db := openPGCatalogFuncsTestDB(t)
		if _, err := db.Exec(`CREATE TABLE orders (id BIGINT PRIMARY KEY, status TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`CREATE INDEX idx_orders_not_void ON orders (status) WHERE status <> 'void'`); err != nil {
			t.Fatalf("CREATE INDEX: %v", err)
		}
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_orders_not_void' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var ddl string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE INDEX idx_orders_not_void ON public.orders USING btree (status) WHERE status <> 'void'`
		if ddl != want {
			t.Fatalf("got %q, want %q", ddl, want)
		}
		if _, err := db.Exec(`DROP INDEX idx_orders_not_void`); err != nil {
			t.Fatalf("DROP INDEX: %v", err)
		}
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("re-exec %q: %v", ddl, err)
		}
	})

	t.Run("unguarded_native_ne_fails_closed", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "raw_orders",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("raw_orders")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      "idx_raw_ne",
			Field:     "status",
			ValueType: collections.IndexValueBSONOrderedV2,
			Components: []collections.IndexComponent{
				{Field: "status", Direction: collections.IndexDirectionAscending},
			},
			PartialFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{
					{Field: "status", Op: collections.IndexPartialOpNe, Value: "void"},
				},
			},
		}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_raw_ne' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var got string
		err = db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
		if err == nil || !strings.Contains(err.Error(), "nullable partial inequality") {
			t.Fatalf("expected nullable inequality error, got (%q, %v)", got, err)
		}
	})

	t.Run("dotted_field_matching_table_prefix_quoted", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "docs",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("docs")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      "idx_docs_prefixed",
			Field:     "title",
			ValueType: collections.IndexValueBSONOrderedV2,
			Components: []collections.IndexComponent{
				{Field: "title", Direction: collections.IndexDirectionAscending},
			},
			PartialFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{
					{Field: "docs.active", Op: collections.IndexPartialOpEq, Value: true},
				},
			},
		}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_docs_prefixed' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var ddl string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE INDEX idx_docs_prefixed ON public.docs USING btree (title) WHERE "docs.active" = true`
		if ddl != want {
			t.Fatalf("got %q, want %q", ddl, want)
		}
		if _, err := db.Exec(`DROP INDEX idx_docs_prefixed`); err != nil {
			t.Fatalf("DROP INDEX: %v", err)
		}
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("re-exec %q: %v", ddl, err)
		}
	})
}

func TestPGIndexDef_FailClosedQuantizedTextOptsAndContextualKeywords(t *testing.T) {
	t.Run("custom_quantized_vector_index_name_fails_closed", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "vecs_custom",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("vecs_custom")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.CreateVectorIndex(collections.VectorIndexDefinition{
			Name:       "idx_vecs_custom",
			Field:      "emb",
			Metric:     collections.VectorMetricCosine,
			Dimensions: 4,
			Strategy:   collections.VectorIndexStrategyColumnGraph,
			QuantizedIndexes: []collections.QuantizedVectorIndexDefinition{
				{Name: "my_custom_sq8", Codec: collections.QuantizedVectorCodecScalarU8},
			},
		}); err != nil {
			t.Fatalf("CreateVectorIndex: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_vecs_custom' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var got string
		err = db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
		if err == nil || !strings.Contains(err.Error(), "custom quantized vector index name") {
			t.Fatalf("expected custom quantized name error, got (%q, %v)", got, err)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("col 1: %v", err)
		}
		if got != "emb" {
			t.Fatalf("col 1 got %q, want %q", got, "emb")
		}
	})

	t.Run("text_index_stop_words_fails_closed", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "notes",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("notes")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
			Name:     "idx_notes_sw",
			Fields:   []collections.TextIndexField{{Field: "body", Weight: 1.0}},
			Analyzer: collections.TextAnalyzerSimple,
			AnalyzerOptions: &collections.TextAnalyzerOptions{
				StopWords: []string{"the", "and"},
			},
		}); err != nil {
			t.Fatalf("CreateTextIndex: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_notes_sw' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var got string
		err = db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
		if err == nil || !strings.Contains(err.Error(), "analyzer options") {
			t.Fatalf("expected analyzer options error, got (%q, %v)", got, err)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("col 1: %v", err)
		}
		if got != "body" {
			t.Fatalf("col 1 got %q, want %q", got, "body")
		}
	})

	t.Run("contextual_keyword_index_name_round_trip", func(t *testing.T) {
		db := openPGCatalogFuncsTestDB(t)
		if _, err := db.Exec(`CREATE TABLE kw_items (id BIGINT PRIMARY KEY, sku TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`CREATE INDEX "if" ON kw_items (sku)`); err != nil {
			t.Fatalf("CREATE INDEX \"if\": %v", err)
		}
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'if' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var ddl string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE INDEX "if" ON public.kw_items USING btree (sku)`
		if ddl != want {
			t.Fatalf("got %q, want %q", ddl, want)
		}
		if _, err := db.Exec(`DROP INDEX "if"`); err != nil {
			t.Fatalf("DROP INDEX: %v", err)
		}
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("re-exec %q: %v", ddl, err)
		}
	})
}

func TestPGIndexDef_MultiNeGuardVectorReprAndOIDCollision(t *testing.T) {
	t.Run("multiple_ne_conditions_share_single_not_null_guard", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "multi_ne_orders",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineDocument,
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("multi_ne_orders")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      "idx_multi_ne",
			Field:     "status",
			ValueType: collections.IndexValueBSONOrderedV2,
			Components: []collections.IndexComponent{
				{Field: "status", Direction: collections.IndexDirectionAscending},
			},
			PartialFilter: &collections.IndexPartialFilter{
				Conditions: []collections.IndexPartialCondition{
					{Field: "status", Op: collections.IndexPartialOpNe, Value: "void"},
					{Field: "status", Op: collections.IndexPartialOpNe, Value: "cancelled"},
					{Field: "status", Op: collections.IndexPartialOpIsNull, Value: false},
				},
			},
		}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_multi_ne' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var ddl string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE INDEX idx_multi_ne ON public.multi_ne_orders USING btree (status) WHERE status <> 'void' AND status <> 'cancelled'`
		if ddl != want {
			t.Fatalf("got %q, want %q", ddl, want)
		}
		if _, err := db.Exec(`DROP INDEX idx_multi_ne`); err != nil {
			t.Fatalf("DROP INDEX: %v", err)
		}
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("re-exec %q: %v", ddl, err)
		}
	})

	t.Run("vector_representation_fails_closed", func(t *testing.T) {
		dir := t.TempDir()
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
		owner, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			t.Fatalf("backenddb.Open: %v", err)
		}
		t.Cleanup(func() { _ = owner.Close() })
		mgr := collections.NewCollectionManager(owner)
		t.Cleanup(func() { _ = mgr.Close() })
		db := tdbsql.OpenDB(mgr)
		db.SetMaxOpenConns(1)
		t.Cleanup(func() { _ = db.Close() })
		ddl := `CREATE TABLE vecs_repr (id INT NOT NULL, emb VECTOR(4) NOT NULL) ENGINE = vector WITH (metric = 'cosine', vector_representation = 'cosine_normalized_f32_v1')`
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("CREATE TABLE vecs_repr: %v", err)
		}
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relkind = 'i' LIMIT 1`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var got string
		err = db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
		if err == nil || !strings.Contains(err.Error(), "representation") {
			t.Fatalf("expected representation error, got (%q, %v)", got, err)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
			t.Fatalf("col 1: %v", err)
		}
		if got != "emb" {
			t.Fatalf("col 1 got %q, want %q", got, "emb")
		}
	})

	t.Run("duplicate_index_oid_collision_fails_closed", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		for _, name := range []string{"coltbl", "coltbl.sub"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: name,
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: collections.DocumentFormatJSON,
				},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", name, err)
			}
		}
		colA, err := mgr.OpenCollection("coltbl")
		if err != nil {
			t.Fatalf("OpenCollection(coltbl): %v", err)
		}
		if _, err := colA.CreateIndex(collections.IndexDefinition{
			Name:      "sub.idx",
			Field:     "a",
			ValueType: collections.IndexValueBSONOrderedV2,
			Components: []collections.IndexComponent{
				{Field: "a", Direction: collections.IndexDirectionAscending},
			},
		}); err != nil {
			t.Fatalf("CreateIndex(coltbl, sub.idx): %v", err)
		}
		colB, err := mgr.OpenCollection("coltbl.sub")
		if err != nil {
			t.Fatalf("OpenCollection(coltbl.sub): %v", err)
		}
		if _, err := colB.CreateIndex(collections.IndexDefinition{
			Name:      "idx",
			Field:     "b",
			ValueType: collections.IndexValueBSONOrderedV2,
			Components: []collections.IndexComponent{
				{Field: "b", Direction: collections.IndexDirectionAscending},
			},
		}); err != nil {
			t.Fatalf("CreateIndex(coltbl.sub, idx): %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oidA, oidB int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'sub.idx' AND relkind = 'i' LIMIT 1`).Scan(&oidA); err != nil {
			t.Fatalf("lookup oidA: %v", err)
		}
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx' AND relkind = 'i' LIMIT 1`).Scan(&oidB); err != nil {
			t.Fatalf("lookup oidB: %v", err)
		}
		if oidA == oidB {
			t.Fatalf("expected distinct OIDs for coltbl/sub.idx and coltbl.sub/idx, both got %d", oidA)
		}
		var gotA, gotB string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oidA).Scan(&gotA); err != nil {
			t.Fatalf("pg_get_indexdef(oidA): %v", err)
		}
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oidB).Scan(&gotB); err != nil {
			t.Fatalf("pg_get_indexdef(oidB): %v", err)
		}
		if !strings.Contains(gotA, `"sub.idx"`) || !strings.Contains(gotB, `idx`) || !strings.Contains(gotB, `coltbl.sub`) {
			t.Fatalf("unexpected indexdefs: gotA=%q gotB=%q", gotA, gotB)
		}
	})
}

func TestPGIndexDef_StoragePolicyFailsClosed(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	t.Cleanup(cleanup)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "sp_tbl",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("sp_tbl")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.CreateIndex(collections.IndexDefinition{
		Name:          "idx_sp_btree",
		Field:         "k",
		ValueType:     collections.IndexValueBSONOrderedV2,
		StoragePolicy: collections.RootStoragePager,
		Components: []collections.IndexComponent{
			{Field: "k", Direction: collections.IndexDirectionAscending},
		},
	}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name:          "idx_sp_text",
		Fields:        []collections.TextIndexField{{Field: "body", Weight: 1.0}},
		Analyzer:      collections.TextAnalyzerSimple,
		StoragePolicy: collections.RootStoragePager,
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}

	db := tdbsql.OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	for _, tc := range []struct {
		name string
		col1 string
	}{
		{name: "idx_sp_btree", col1: "k"},
		{name: "idx_sp_text", col1: "body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var oid int64
			if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = $1 AND relkind = 'i'`, tc.name).Scan(&oid); err != nil {
				t.Fatalf("lookup oid: %v", err)
			}
			var got string
			err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&got)
			if err == nil || !strings.Contains(err.Error(), "storage policy") {
				t.Fatalf("expected storage policy error, got (%q, %v)", got, err)
			}
			if err := db.QueryRow(`SELECT pg_get_indexdef($1, 1, false)`, oid).Scan(&got); err != nil {
				t.Fatalf("col 1: %v", err)
			}
			if got != tc.col1 {
				t.Fatalf("col 1 got %q, want %q", got, tc.col1)
			}
		})
	}
}

func TestPGIndexDef_PublicPrefixAndMultiNeIdempotentRoundTrip(t *testing.T) {
	t.Run("public_prefixed_collection_quotes_single_ident", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		t.Cleanup(cleanup)
		for _, name := range []string{"items", "public.items"} {
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name: name,
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: collections.DocumentFormatJSON,
				},
			}); err != nil {
				t.Fatalf("CreateCollection(%s): %v", name, err)
			}
		}
		col, err := mgr.OpenCollection("public.items")
		if err != nil {
			t.Fatalf("OpenCollection(public.items): %v", err)
		}
		if _, err := col.CreateIndex(collections.IndexDefinition{
			Name:      "idx_pub_items_sku",
			Field:     "sku",
			ValueType: collections.IndexValueBSONOrderedV2,
			Components: []collections.IndexComponent{
				{Field: "sku", Direction: collections.IndexDirectionAscending},
			},
		}); err != nil {
			t.Fatalf("CreateIndex: %v", err)
		}
		db := tdbsql.OpenDB(mgr)
		t.Cleanup(func() { _ = db.Close() })
		var oid int64
		if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_pub_items_sku' AND relkind = 'i'`).Scan(&oid); err != nil {
			t.Fatalf("lookup oid: %v", err)
		}
		var ddl string
		if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
			t.Fatalf("pg_get_indexdef: %v", err)
		}
		want := `CREATE INDEX idx_pub_items_sku ON "public.items" USING btree (sku)`
		if ddl != want {
			t.Fatalf("got %q, want %q", ddl, want)
		}
		if _, err := db.Exec(`DROP INDEX idx_pub_items_sku`); err != nil {
			t.Fatalf("DROP INDEX: %v", err)
		}
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("re-exec %q: %v", ddl, err)
		}
		plainCol, err := mgr.OpenCollection("items")
		if err != nil {
			t.Fatalf("OpenCollection(items): %v", err)
		}
		if len(plainCol.Meta().Indexes) != 0 {
			t.Fatalf("expected index on public.items, got plain items indexes=%+v", plainCol.Meta().Indexes)
		}
		pubCol, err := mgr.OpenCollection("public.items")
		if err != nil {
			t.Fatalf("OpenCollection(public.items) after replay: %v", err)
		}
		if len(pubCol.Meta().Indexes) != 1 || pubCol.Meta().Indexes[0].Name != "idx_pub_items_sku" {
			t.Fatalf("expected recreated index on public.items, got %+v", pubCol.Meta().Indexes)
		}
	})

	t.Run("multi_ne_round_trip_stable_across_two_cycles", func(t *testing.T) {
		db := openPGCatalogFuncsTestDB(t)
		if _, err := db.Exec(`CREATE TABLE jobs (id BIGINT PRIMARY KEY, status TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := db.Exec(`CREATE INDEX idx_jobs_active ON jobs (status) WHERE status <> 'void' AND status <> 'cancelled'`); err != nil {
			t.Fatalf("CREATE INDEX: %v", err)
		}
		want := `CREATE INDEX idx_jobs_active ON public.jobs USING btree (status) WHERE status <> 'void' AND status <> 'cancelled'`
		for cycle := 1; cycle <= 2; cycle++ {
			var oid int64
			if err := db.QueryRow(`SELECT oid FROM pg_catalog.pg_class WHERE relname = 'idx_jobs_active' AND relkind = 'i'`).Scan(&oid); err != nil {
				t.Fatalf("cycle %d lookup oid: %v", cycle, err)
			}
			var ddl string
			if err := db.QueryRow(`SELECT pg_get_indexdef($1, 0, false)`, oid).Scan(&ddl); err != nil {
				t.Fatalf("cycle %d pg_get_indexdef: %v", cycle, err)
			}
			if ddl != want {
				t.Fatalf("cycle %d got %q, want %q", cycle, ddl, want)
			}
			if _, err := db.Exec(`DROP INDEX idx_jobs_active`); err != nil {
				t.Fatalf("cycle %d DROP INDEX: %v", cycle, err)
			}
			if _, err := db.Exec(ddl); err != nil {
				t.Fatalf("cycle %d re-exec %q: %v", cycle, ddl, err)
			}
		}
	})
}
