package pgwire

import (
	"bytes"
	"strings"
	"testing"

	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func TestPGWire_DefaultEngineDocument(t *testing.T) {
	formats := []struct {
		name   string
		format collections.DocumentFormat
	}{
		{name: "template-v1", format: collections.DocumentFormatTemplateV1},
		{name: "json", format: collections.DocumentFormatJSON},
		{name: "bson", format: collections.DocumentFormatBSON},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			env := startTestServer(t, Config{
				DefaultEngine: "document",
				DefaultFormat: tc.format,
			})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			accountsDDL := `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL DEFAULT 0)`
			if res := c.simpleQuery(accountsDDL); res.err != nil {
				t.Fatalf("CREATE TABLE accounts: %v", res.err)
			}
			transfersDDL := `CREATE TABLE transfers (id BIGSERIAL PRIMARY KEY, from_id BIGINT NOT NULL, to_id BIGINT NOT NULL, amount BIGINT NOT NULL)`
			if res := c.simpleQuery(transfersDDL); res.err != nil {
				t.Fatalf("CREATE TABLE transfers: %v", res.err)
			}
			explicitRowDDL := `CREATE TABLE explicit_row (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) ENGINE = row`
			if res := c.simpleQuery(explicitRowDDL); res.err != nil {
				t.Fatalf("CREATE TABLE explicit_row: %v", res.err)
			}

			// Explicit WITH (document_format = ...) overrides DefaultFormat.
			overrideFormat := collections.DocumentFormatBSON
			if tc.format == collections.DocumentFormatBSON {
				overrideFormat = collections.DocumentFormatJSON
			}
			overrideFmtDDL := `CREATE TABLE override_fmt (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) WITH (document_format = '` + string(overrideFormat) + `')`
			if res := c.simpleQuery(overrideFmtDDL); res.err != nil {
				t.Fatalf("CREATE TABLE override_fmt: %v", res.err)
			}

			// Existing WITH option without document_format merges DefaultFormat cleanly.
			mergedWithDDL := `CREATE TABLE merged_with (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) WITH (compression_profile = 'balanced')`
			if res := c.simpleQuery(mergedWithDDL); res.err != nil {
				t.Fatalf("CREATE TABLE merged_with: %v", res.err)
			}

			for _, table := range []string{"accounts", "transfers", "merged_with"} {
				col, err := env.mgr.OpenCollection(table)
				if err != nil {
					t.Fatalf("OpenCollection(%s): %v", table, err)
				}
				opts := col.Meta().Options
				if opts.Engine != collections.EngineDocument {
					t.Fatalf("%s Engine = %q, want %q", table, opts.Engine, collections.EngineDocument)
				}
				if opts.DocumentFormat != tc.format {
					t.Fatalf("%s DocumentFormat = %q, want %q", table, opts.DocumentFormat, tc.format)
				}
				if opts.RowSchema != nil {
					t.Fatalf("%s RowSchema = %+v, want nil", table, opts.RowSchema)
				}
				if opts.DocumentConstraints == nil || !opts.DocumentConstraints.OrderedPrimaryKeyIDs {
					t.Fatalf("%s DocumentConstraints = %+v, want non-nil with OrderedPrimaryKeyIDs=true", table, opts.DocumentConstraints)
				}
			}

			overrideCol, err := env.mgr.OpenCollection("override_fmt")
			if err != nil {
				t.Fatalf("OpenCollection(override_fmt): %v", err)
			}
			overrideOpts := overrideCol.Meta().Options
			if overrideOpts.Engine != collections.EngineDocument {
				t.Fatalf("override_fmt Engine = %q, want %q", overrideOpts.Engine, collections.EngineDocument)
			}
			if overrideOpts.DocumentFormat != overrideFormat {
				t.Fatalf("override_fmt DocumentFormat = %q, want %q", overrideOpts.DocumentFormat, overrideFormat)
			}
			if overrideOpts.RowSchema != nil || overrideOpts.DocumentConstraints == nil || !overrideOpts.DocumentConstraints.OrderedPrimaryKeyIDs {
				t.Fatalf("override_fmt unexpected schema/constraints: RowSchema=%+v DocumentConstraints=%+v", overrideOpts.RowSchema, overrideOpts.DocumentConstraints)
			}

			rowCol, err := env.mgr.OpenCollection("explicit_row")
			if err != nil {
				t.Fatalf("OpenCollection(explicit_row): %v", err)
			}
			rowOpts := rowCol.Meta().Options
			if rowOpts.Engine != collections.EngineRow {
				t.Fatalf("explicit_row Engine = %q, want %q", rowOpts.Engine, collections.EngineRow)
			}
			if rowOpts.RowSchema == nil || !rowOpts.RowSchema.OrderedPrimaryKeyIDs {
				t.Fatalf("explicit_row RowSchema = %+v, want non-nil with OrderedPrimaryKeyIDs=true", rowOpts.RowSchema)
			}

			// Verify uniquePKCol and isSingleRowAtomicDML recognize declared PK on ENGINE = document tables.
			h := &connHandler{srv: env.srv}
			if got := h.uniquePKCol("accounts"); got != "id" {
				t.Fatalf("uniquePKCol(accounts) = %q, want %q", got, "id")
			}
			if got := h.uniquePKCol("transfers"); got != "id" {
				t.Fatalf("uniquePKCol(transfers) = %q, want %q", got, "id")
			}

			for _, q := range []string{
				`UPDATE accounts SET balance = $2 WHERE id = $1`,
				`DELETE FROM accounts WHERE id = $1`,
			} {
				ast, err := tdbsql.Parse(q)
				if err != nil {
					t.Fatalf("Parse(%q): %v", q, err)
				}
				if !h.isSingleRowAtomicDML(ast) {
					t.Fatalf("expected isSingleRowAtomicDML == true for %q on ENGINE = document table", q)
				}
			}

			for _, q := range []string{
				`UPDATE accounts SET id = $2 WHERE id = $1`,
				`UPDATE accounts SET balance = balance + $2 WHERE id = $1`,
				`UPDATE accounts SET balance = $2 WHERE id = $1 AND balance > 0`,
			} {
				ast, err := tdbsql.Parse(q)
				if err != nil {
					t.Fatalf("Parse(%q): %v", q, err)
				}
				if h.isSingleRowAtomicDML(ast) {
					t.Fatalf("expected isSingleRowAtomicDML == false for %q", q)
				}
			}
		})
	}
}

func TestPGWire_RewriteCreateTableDefaultEngineDocument(t *testing.T) {
	chEmpty := &connHandler{srv: &Server{cfg: Config{DefaultEngine: ""}}}
	plain := `CREATE TABLE t (id BIGINT PRIMARY KEY)`
	if got := chEmpty.rewriteCreateTableDefaultEngine(plain); got != plain {
		t.Fatalf("DefaultEngine=\"\" mutated SQL: got %q, want %q", got, plain)
	}
	chAuto := &connHandler{srv: &Server{cfg: Config{DefaultEngine: "auto", DefaultFormat: collections.DocumentFormatJSON}}}
	if got := chAuto.rewriteCreateTableDefaultEngine(plain); got != plain {
		t.Fatalf("DefaultEngine=\"auto\" mutated SQL: got %q, want %q", got, plain)
	}

	chDoc := &connHandler{srv: &Server{cfg: Config{DefaultEngine: "document"}}}

	cases := []struct {
		name      string
		in        string
		wantExact string
		wantEng   string
	}{
		{
			name:    "plain",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY)`,
			wantEng: "document",
		},
		{
			name:    "semicolon",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY);`,
			wantEng: "document",
		},
		{
			name:    "with_clause",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (document_format = 'json')`,
			wantEng: "document",
		},
		{
			name:    "trailing_comment",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) -- note`,
			wantEng: "document",
		},
		{
			name:      "explicit_row_preserved",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY) ENGINE = row`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY) ENGINE = row`,
			wantEng:   "row",
		},
		{
			name:      "explicit_document_preserved",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY) ENGINE = document`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY) ENGINE = document`,
			wantEng:   "document",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := chDoc.rewriteCreateTableDefaultEngine(tc.in)
			if tc.wantExact != "" && got != tc.wantExact {
				t.Fatalf("got %q, want %q", got, tc.wantExact)
			}
			stmt, err := tdbsql.Parse(got)
			if err != nil {
				t.Fatalf("Parse(%q): %v", got, err)
			}
			ct, ok := stmt.(*tdbsql.CreateTableStmt)
			if !ok || !strings.EqualFold(ct.Engine, tc.wantEng) {
				t.Fatalf("parsed stmt = %T (%+v), want CreateTableStmt with Engine=%q", stmt, stmt, tc.wantEng)
			}
		})
	}

	// Verify AS clause stops scan before AS without swallowing SELECT.
	ctas := `CREATE TABLE t AS SELECT 1`
	gotCTAS := chDoc.rewriteCreateTableDefaultEngine(ctas)
	wantSubstr := "\n ENGINE = document AS SELECT 1"
	if !strings.Contains(gotCTAS, wantSubstr) {
		t.Fatalf("CTAS rewrite = %q, want substring %q", gotCTAS, wantSubstr)
	}

	// Verify DefaultFormat injection and WITH merging when DefaultEngine="document".
	chDocJSON := &connHandler{srv: &Server{cfg: Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON}}}
	fmtCases := []struct {
		name      string
		in        string
		wantSub   string
		notSub    string
		wantExact string
	}{
		{
			name:    "plain_injects_engine_and_format",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY)`,
			wantSub: "\n ENGINE = document WITH (document_format = 'json') ",
		},
		{
			name:    "semicolon_before_semi",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY);`,
			wantSub: "\n ENGINE = document WITH (document_format = 'json') ;",
		},
		{
			name:    "trailing_comment_terminated",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) -- note`,
			wantSub: "-- note\n ENGINE = document WITH (document_format = 'json') ",
		},
		{
			name:    "merge_existing_with_option",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'balanced')`,
			wantSub: "WITH (document_format = 'json', compression_profile = 'balanced')",
		},
		{
			name:      "merge_empty_with_left_for_parser_error",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH ()`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH ()`,
		},
		{
			name:    "preserve_explicit_document_format",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (document_format = 'bson')`,
			wantSub: "WITH (document_format = 'bson')",
			notSub:  "'json'",
		},
		{
			name:    "preserve_explicit_whitespace_quoted_document_format",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (" document_format " = 'bson')`,
			wantSub: `WITH (" document_format " = 'bson')`,
			notSub:  "'json'",
		},
		{
			name:      "preserve_explicit_row_with_options",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'balanced') ENGINE = row`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'balanced') ENGINE = row`,
		},
		{
			name:    "ctas_injects_engine_without_pinning_format",
			in:      `CREATE TABLE t AS SELECT 1`,
			wantSub: "\n ENGINE = document AS SELECT 1",
			notSub:  "document_format",
		},
		{
			name:    "value_named_document_format_not_confused_with_key",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'document_format')`,
			wantSub: "WITH (document_format = 'json', compression_profile = 'document_format')",
		},
		{
			name:    "table_named_engine_not_confused_with_engine_clause",
			in:      `CREATE TABLE public.engine (id BIGINT PRIMARY KEY)`,
			wantSub: "\n ENGINE = document WITH (document_format = 'json') ",
		},
		{
			name:      "partition_by_left_unchanged",
			in:        `CREATE TABLE p (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) PARTITION BY RANGE (id)`,
			wantExact: `CREATE TABLE p (id BIGINT PRIMARY KEY, val BIGINT NOT NULL) PARTITION BY RANGE (id)`,
		},
		{
			name:      "partition_of_left_unchanged",
			in:        `CREATE TABLE p_0 PARTITION OF p FOR VALUES FROM (0) TO (100)`,
			wantExact: `CREATE TABLE p_0 PARTITION OF p FOR VALUES FROM (0) TO (100)`,
		},
		{
			name:      "nullable_typed_cols_stay_row",
			in:        `CREATE TABLE t (n BIGINT)`,
			wantExact: `CREATE TABLE t (n BIGINT)`,
		},
		{
			name:      "uuid_col_stays_row",
			in:        `CREATE TABLE t (id UUID PRIMARY KEY)`,
			wantExact: `CREATE TABLE t (id UUID PRIMARY KEY)`,
		},
		{
			name:      "generated_col_stays_row",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY, d BIGINT GENERATED ALWAYS AS (id * 2) STORED)`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY, d BIGINT GENERATED ALWAYS AS (id * 2) STORED)`,
		},
		{
			name:      "array_col_stays_row",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY, tags TEXT[])`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY, tags TEXT[])`,
		},
		{
			name:      "inline_check_stays_row",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT CHECK (x > 0))`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT CHECK (x > 0))`,
		},
		{
			name:      "table_check_stays_row",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT, CHECK (x > 0))`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY, x BIGINT, CHECK (x > 0))`,
		},
		{
			name:      "inline_fk_stays_row",
			in:        `CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id))`,
			wantExact: `CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES p(id))`,
		},
		{
			name:      "table_fk_stays_row",
			in:        `CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES p(id))`,
			wantExact: `CREATE TABLE c (id BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES p(id))`,
		},
		{
			name:      "like_stays_row",
			in:        `CREATE TABLE copy (LIKE source)`,
			wantExact: `CREATE TABLE copy (LIKE source)`,
		},
		{
			name:      "declared_id_stays_row",
			in:        `CREATE TABLE t (_id TEXT PRIMARY KEY, value BIGINT)`,
			wantExact: `CREATE TABLE t (_id TEXT PRIMARY KEY, value BIGINT)`,
		},
		{
			name:      "order_by_stays_row",
			in:        `CREATE TABLE order_t (id BIGINT PRIMARY KEY, score DOUBLE) ORDER BY (score, id)`,
			wantExact: `CREATE TABLE order_t (id BIGINT PRIMARY KEY, score DOUBLE) ORDER BY (score, id)`,
		},
		{
			name:      "unique_jsonb_stays_row",
			in:        `CREATE TABLE uq_json_t (id BIGINT PRIMARY KEY, doc JSONB UNIQUE)`,
			wantExact: `CREATE TABLE uq_json_t (id BIGINT PRIMARY KEY, doc JSONB UNIQUE)`,
		},
		{
			name:      "table_unique_vector_stays_row",
			in:        `CREATE TABLE uq_vec_t (id BIGINT PRIMARY KEY, emb VECTOR, UNIQUE (emb))`,
			wantExact: `CREATE TABLE uq_vec_t (id BIGINT PRIMARY KEY, emb VECTOR, UNIQUE (emb))`,
		},
		{
			name:      "unique_bytea_bson_stays_row",
			in:        `CREATE TABLE uq_b_t (id BIGINT PRIMARY KEY, raw BYTEA UNIQUE) WITH (document_format = 'bson')`,
			wantExact: `CREATE TABLE uq_b_t (id BIGINT PRIMARY KEY, raw BYTEA UNIQUE) WITH (document_format = 'bson')`,
		},
		{
			name:      "unique_bytes_bson_stays_row",
			in:        `CREATE TABLE uq_bytes_t (id BIGINT PRIMARY KEY, raw BYTES UNIQUE) WITH (document_format = 'bson')`,
			wantExact: `CREATE TABLE uq_bytes_t (id BIGINT PRIMARY KEY, raw BYTES UNIQUE) WITH (document_format = 'bson')`,
		},
		{
			name:      "unique_binary_bson_stays_row",
			in:        `CREATE TABLE uq_bin_t (id BIGINT PRIMARY KEY, raw BINARY UNIQUE) WITH (document_format = 'bson')`,
			wantExact: `CREATE TABLE uq_bin_t (id BIGINT PRIMARY KEY, raw BINARY UNIQUE) WITH (document_format = 'bson')`,
		},
		{
			name:      "unique_varbinary_bson_stays_row",
			in:        `CREATE TABLE uq_vbin_t (id BIGINT PRIMARY KEY, raw VARBINARY UNIQUE) WITH (document_format = 'bson')`,
			wantExact: `CREATE TABLE uq_vbin_t (id BIGINT PRIMARY KEY, raw VARBINARY UNIQUE) WITH (document_format = 'bson')`,
		},
		{
			name:      "unique_domain_bson_stays_row",
			in:        `CREATE TABLE uq_dom_t (id BIGINT PRIMARY KEY, payload binary_payload UNIQUE) WITH (document_format = 'bson')`,
			wantExact: `CREATE TABLE uq_dom_t (id BIGINT PRIMARY KEY, payload binary_payload UNIQUE) WITH (document_format = 'bson')`,
		},
		{
			name:      "table_unique_folded_bytea_bson_stays_row",
			in:        `CREATE TABLE uq_fold_t (id BIGINT PRIMARY KEY, payload BYTEA, UNIQUE(PAYLOAD)) WITH (document_format = 'bson')`,
			wantExact: `CREATE TABLE uq_fold_t (id BIGINT PRIMARY KEY, payload BYTEA, UNIQUE(PAYLOAD)) WITH (document_format = 'bson')`,
		},
		{
			name:    "unique_text_gets_document",
			in:      `CREATE TABLE uq_txt_t (id BIGINT PRIMARY KEY, email TEXT UNIQUE)`,
			wantSub: "\n ENGINE = document WITH (document_format = 'json') ",
		},
		{
			name:      "domain_array_col_stays_row",
			in:        `CREATE TABLE dom_arr_t (id BIGINT PRIMARY KEY, tags tags_type)`,
			wantExact: `CREATE TABLE dom_arr_t (id BIGINT PRIMARY KEY, tags tags_type)`,
		},
		{
			name:      "domain_uuid_col_stays_row",
			in:        `CREATE TABLE dom_uid_t (id BIGINT PRIMARY KEY, uid uid_type)`,
			wantExact: `CREATE TABLE dom_uid_t (id BIGINT PRIMARY KEY, uid uid_type)`,
		},
		{
			name:    "non_unique_jsonb_and_bytea_get_document",
			in:      `CREATE TABLE doc_jb_t (id BIGINT PRIMARY KEY, doc JSONB, raw BYTEA)`,
			wantSub: "\n ENGINE = document WITH (document_format = 'json') ",
		},
	}
	for _, tc := range fmtCases {
		t.Run(tc.name, func(t *testing.T) {
			got := chDocJSON.rewriteCreateTableDefaultEngine(tc.in)
			if tc.wantExact != "" && got != tc.wantExact {
				t.Fatalf("got %q, want %q", got, tc.wantExact)
			}
			if tc.wantSub != "" && !strings.Contains(got, tc.wantSub) {
				t.Fatalf("got %q, want substring %q", got, tc.wantSub)
			}
			if tc.notSub != "" && strings.Contains(got, tc.notSub) {
				t.Fatalf("got %q, did not want substring %q", got, tc.notSub)
			}
		})
	}

	// Verify DefaultFormat is NOT injected when DefaultEngine="row".
	chRowJSON := &connHandler{srv: &Server{cfg: Config{DefaultEngine: "row", DefaultFormat: collections.DocumentFormatJSON}}}
	gotRow := chRowJSON.rewriteCreateTableDefaultEngine(plain)
	if strings.Contains(gotRow, "document_format") {
		t.Fatalf("DefaultEngine=row unexpectedly injected document_format: %q", gotRow)
	}
}

func TestPGWire_DefaultEngineDocument_ReviewRegressions(t *testing.T) {
	t.Run("partition_parent_and_child_engines", func(t *testing.T) {
		env := startDurableTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		// Implicit row parent and child.
		if res := c.simpleQuery(`CREATE TABLE part_row (id BIGINT NOT NULL, val BIGINT) PARTITION BY RANGE (id)`); res.err != nil {
			t.Fatalf("CREATE TABLE part_row: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE part_row_0 PARTITION OF part_row FOR VALUES FROM (0) TO (10)`); res.err != nil {
			t.Fatalf("CREATE TABLE part_row_0: %v", res.err)
		}
		for _, name := range []string{"part_row", "part_row_0"} {
			col, err := env.mgr.OpenCollection(name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", name, err)
			}
			if got := col.Meta().Options.Engine; got != collections.EngineRow {
				t.Fatalf("%s Engine = %q, want %q", name, got, collections.EngineRow)
			}
		}

		// Explicit hybrid parent and child inheriting parent engine.
		if res := c.simpleQuery(`CREATE TABLE part_hyb (id BIGINT NOT NULL, val BIGINT) ENGINE = hybrid PARTITION BY RANGE (id)`); res.err != nil {
			t.Fatalf("CREATE TABLE part_hyb: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE part_hyb_0 PARTITION OF part_hyb FOR VALUES FROM (0) TO (10)`); res.err != nil {
			t.Fatalf("CREATE TABLE part_hyb_0: %v", res.err)
		}
		col, err := env.mgr.OpenCollection("part_hyb_0")
		if err != nil {
			t.Fatalf("OpenCollection(part_hyb_0): %v", err)
		}
		if got := col.Meta().Options.Engine; got != collections.EngineHybrid {
			t.Fatalf("part_hyb_0 Engine = %q, want %q", got, collections.EngineHybrid)
		}
	})

	t.Run("ctas_bytea_auto_bson_under_json_default", func(t *testing.T) {
		env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE ctas_src (id BIGINT PRIMARY KEY, payload BYTEA NOT NULL) ENGINE = row`); res.err != nil {
			t.Fatalf("CREATE TABLE ctas_src: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO ctas_src (id, payload) VALUES (1, '\x010203')`); res.err != nil {
			t.Fatalf("INSERT ctas_src: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE ctas_doc AS SELECT id, payload FROM ctas_src`); res.err != nil {
			t.Fatalf("CREATE TABLE ctas_doc AS SELECT: %v", res.err)
		}
		col, err := env.mgr.OpenCollection("ctas_doc")
		if err != nil {
			t.Fatalf("OpenCollection(ctas_doc): %v", err)
		}
		opts := col.Meta().Options
		if opts.Engine != collections.EngineDocument {
			t.Fatalf("ctas_doc Engine = %q, want %q", opts.Engine, collections.EngineDocument)
		}
		if opts.DocumentFormat != collections.DocumentFormatBSON {
			t.Fatalf("ctas_doc DocumentFormat = %q, want %q", opts.DocumentFormat, collections.DocumentFormatBSON)
		}
	})

	t.Run("uuid_generated_and_nullable_typed_stay_row", func(t *testing.T) {
		env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE uuid_t (id UUID PRIMARY KEY, name TEXT NOT NULL)`); res.err != nil {
			t.Fatalf("CREATE TABLE uuid_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE gen_t (id BIGINT PRIMARY KEY, doubled BIGINT GENERATED ALWAYS AS (id * 2) STORED)`); res.err != nil {
			t.Fatalf("CREATE TABLE gen_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE nullable_t (n BIGINT)`); res.err != nil {
			t.Fatalf("CREATE TABLE nullable_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE public.engine (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`); res.err != nil {
			t.Fatalf("CREATE TABLE public.engine: %v", res.err)
		}

		for _, name := range []string{"uuid_t", "gen_t", "nullable_t"} {
			col, err := env.mgr.OpenCollection(name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", name, err)
			}
			if got := col.Meta().Options.Engine; got != collections.EngineRow {
				t.Fatalf("%s Engine = %q, want %q", name, got, collections.EngineRow)
			}
		}

		// Nullable typed column must still reject invalid numeric input.
		if res := c.simpleQuery(`INSERT INTO nullable_t (n) VALUES ('not a number')`); res.err == nil {
			t.Fatalf("expected INSERT invalid bigint into nullable_t to fail, got nil error")
		}

		// Table named public.engine must still receive ENGINE = document.
		engCol, err := env.mgr.OpenCollection("engine")
		if err != nil {
			t.Fatalf("OpenCollection(engine): %v", err)
		}
		if opts := engCol.Meta().Options; opts.Engine != collections.EngineDocument || opts.DocumentConstraints == nil || !opts.DocumentConstraints.OrderedPrimaryKeyIDs {
			t.Fatalf("engine table opts = %+v, want EngineDocument with OrderedPrimaryKeyIDs=true", opts)
		}
	})

	t.Run("shadowed_table_search_path_fails_closed", func(t *testing.T) {
		env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE shadow_t (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`); res.err != nil {
			t.Fatalf("CREATE TABLE public.shadow_t: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO shadow_t (id, val) VALUES (1, 100)`); res.err != nil {
			t.Fatalf("INSERT public.shadow_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE SCHEMA s2`); res.err != nil {
			t.Fatalf("CREATE SCHEMA s2: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE s2.shadow_t (id BIGINT, val BIGINT)`); res.err != nil {
			t.Fatalf("CREATE TABLE s2.shadow_t: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO s2.shadow_t (id, val) VALUES (1, 10), (1, 20)`); res.err != nil {
			t.Fatalf("INSERT s2.shadow_t: %v", res.err)
		}

		// Without search_path modification, public.shadow_t PK fast-path applies.
		astDel, err := tdbsql.Parse(`DELETE FROM shadow_t WHERE id = $1`)
		if err != nil {
			t.Fatalf("Parse DELETE: %v", err)
		}
		hDefault := &connHandler{srv: env.srv}
		if !hDefault.isSingleRowAtomicDML(astDel) {
			t.Fatalf("expected isSingleRowAtomicDML == true for default search_path")
		}
		// With search_path touched, uniquePKCol fails closed to retain implicit tx.
		hShadow := &connHandler{srv: env.srv, searchPathTouched: true}
		if got := hShadow.uniquePKCol("shadow_t"); got != "" {
			t.Fatalf("expected uniquePKCol == \"\" when searchPathTouched=true, got %q", got)
		}
		if hShadow.isSingleRowAtomicDML(astDel) {
			t.Fatalf("expected isSingleRowAtomicDML == false when searchPathTouched=true")
		}

		// Wire-level extended-protocol DELETE under SET search_path = s2 deletes both
		// duplicate rows in s2.shadow_t while leaving public.shadow_t untouched.
		if res := c.simpleQuery(`SET search_path = s2`); res.err != nil {
			t.Fatalf("SET search_path = s2: %v", res.err)
		}
		c.writeParse("del_shadow", `DELETE FROM shadow_t WHERE id = $1`, []uint32{OIDInt8})
		c.writeBind("", "del_shadow", []int16{FormatText}, [][]byte{[]byte("1")}, nil)
		c.writeExecute("", 0)
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respBindComplete)
		expectCommandComplete(t, c, "DELETE 2")
		expectReady(t, c, 'I')

		if res := c.simpleQuery(`SELECT COUNT(*) FROM public.shadow_t`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" {
			t.Fatalf("expected public.shadow_t to retain 1 row, got %+v", res)
		}
		if res := c.simpleQuery(`SELECT COUNT(*) FROM s2.shadow_t`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
			t.Fatalf("expected s2.shadow_t to have 0 rows, got %+v", res)
		}
	})

	t.Run("check_fk_like_and_declared_id_stay_row", func(t *testing.T) {
		env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE chk_inline_t (id BIGINT PRIMARY KEY, x BIGINT CHECK (x > 0))`); res.err != nil {
			t.Fatalf("CREATE TABLE chk_inline_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE chk_table_t (id BIGINT PRIMARY KEY, x BIGINT, CHECK (x > 0))`); res.err != nil {
			t.Fatalf("CREATE TABLE chk_table_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE fk_parent (id BIGINT PRIMARY KEY) ENGINE = row`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_parent: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE fk_inline_t (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES fk_parent(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_inline_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE fk_table_t (id BIGINT PRIMARY KEY, pid BIGINT, FOREIGN KEY (pid) REFERENCES fk_parent(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_table_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE like_copy (LIKE fk_parent)`); res.err != nil {
			t.Fatalf("CREATE TABLE like_copy: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE declared_id_t (_id TEXT PRIMARY KEY, value BIGINT)`); res.err != nil {
			t.Fatalf("CREATE TABLE declared_id_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE order_t (id BIGINT PRIMARY KEY, score DOUBLE) ORDER BY (score, id)`); res.err != nil {
			t.Fatalf("CREATE TABLE order_t: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE uq_json_t (id BIGINT PRIMARY KEY, doc JSONB UNIQUE)`); res.err != nil {
			t.Fatalf("CREATE TABLE uq_json_t: %v", res.err)
		}

		for _, name := range []string{"chk_inline_t", "chk_table_t", "fk_inline_t", "fk_table_t", "like_copy", "declared_id_t", "order_t", "uq_json_t"} {
			col, err := env.mgr.OpenCollection(name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", name, err)
			}
			if got := col.Meta().Options.Engine; got != collections.EngineRow {
				t.Fatalf("%s Engine = %q, want %q", name, got, collections.EngineRow)
			}
		}

		// Under DefaultEngine=document, DefaultFormat=bson, plain CREATE TABLE with
		// binary-alias UNIQUE columns must stay ENGINE = row (without injecting bson).
		bsonEnv := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatBSON})
		bc := dialPG(t, "tcp", bsonEnv.addr, false)
		defer bc.close()
		if res := bc.simpleQuery(`CREATE DOMAIN binary_payload AS BYTEA`); res.err != nil {
			t.Fatalf("CREATE DOMAIN binary_payload: %v", res.err)
		}
		for _, tc := range []struct {
			name string
			ddl  string
		}{
			{"uq_bytes_bson_t", `CREATE TABLE uq_bytes_bson_t (id BIGINT PRIMARY KEY, raw BYTES UNIQUE)`},
			{"uq_binary_bson_t", `CREATE TABLE uq_binary_bson_t (id BIGINT PRIMARY KEY, raw BINARY UNIQUE)`},
			{"uq_varbinary_bson_t", `CREATE TABLE uq_varbinary_bson_t (id BIGINT PRIMARY KEY, raw VARBINARY UNIQUE)`},
			{"uq_domain_bson_t", `CREATE TABLE uq_domain_bson_t (id BIGINT PRIMARY KEY, payload binary_payload UNIQUE)`},
			{"uq_folded_bytea_bson_t", `CREATE TABLE uq_folded_bytea_bson_t (id BIGINT PRIMARY KEY, payload BYTEA, UNIQUE(PAYLOAD))`},
		} {
			if res := bc.simpleQuery(tc.ddl); res.err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.name, res.err)
			}
			col, err := bsonEnv.mgr.OpenCollection(tc.name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", tc.name, err)
			}
			if got := col.Meta().Options.Engine; got != collections.EngineRow {
				t.Fatalf("%s Engine = %q, want %q", tc.name, got, collections.EngineRow)
			}
		}

		// Domain-wrapped array and UUID columns must stay ENGINE = row.
		if res := bc.simpleQuery(`CREATE DOMAIN tags_type AS TEXT[]`); res.err != nil {
			t.Fatalf("CREATE DOMAIN tags_type: %v", res.err)
		}
		if res := bc.simpleQuery(`CREATE DOMAIN uid_type AS UUID`); res.err != nil {
			t.Fatalf("CREATE DOMAIN uid_type: %v", res.err)
		}
		for _, tc := range []struct {
			name string
			ddl  string
		}{
			{"dom_tags_t", `CREATE TABLE dom_tags_t (id BIGINT PRIMARY KEY, tags tags_type)`},
			{"dom_uid_t", `CREATE TABLE dom_uid_t (id BIGINT PRIMARY KEY, uid uid_type)`},
		} {
			if res := bc.simpleQuery(tc.ddl); res.err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tc.name, res.err)
			}
			col, err := bsonEnv.mgr.OpenCollection(tc.name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", tc.name, err)
			}
			if got := col.Meta().Options.Engine; got != collections.EngineRow {
				t.Fatalf("%s Engine = %q, want %q", tc.name, got, collections.EngineRow)
			}
		}

		// Scalar UNIQUE column and non-UNIQUE JSONB/BYTEA columns still get ENGINE = document.
		if res := bc.simpleQuery(`CREATE TABLE uq_email_doc_t (id BIGINT PRIMARY KEY, email TEXT UNIQUE)`); res.err != nil {
			t.Fatalf("CREATE TABLE uq_email_doc_t: %v", res.err)
		}
		if res := bc.simpleQuery(`CREATE TABLE non_uq_jb_doc_t (id BIGINT PRIMARY KEY, doc JSONB, raw BYTEA)`); res.err != nil {
			t.Fatalf("CREATE TABLE non_uq_jb_doc_t: %v", res.err)
		}
		for _, name := range []string{"uq_email_doc_t", "non_uq_jb_doc_t"} {
			col, err := bsonEnv.mgr.OpenCollection(name)
			if err != nil {
				t.Fatalf("OpenCollection(%s): %v", name, err)
			}
			if opts := col.Meta().Options; opts.Engine != collections.EngineDocument || opts.DocumentFormat != collections.DocumentFormatBSON {
				t.Fatalf("%s opts = %+v, want EngineDocument + DocumentFormatBSON", name, opts)
			}
		}
	})

	t.Run("foreign_key_referencing_default_document_parent", func(t *testing.T) {
		env := startNativeTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE fk_def_parent (id BIGINT PRIMARY KEY)`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_def_parent: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE fk_def_child (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES fk_def_parent(id))`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_def_child: %v", res.err)
		}

		parentCol, err := env.mgr.OpenCollection("fk_def_parent")
		if err != nil {
			t.Fatalf("OpenCollection(fk_def_parent): %v", err)
		}
		if opts := parentCol.Meta().Options; opts.Engine != collections.EngineDocument || opts.DocumentConstraints == nil || !opts.DocumentConstraints.OrderedPrimaryKeyIDs {
			t.Fatalf("fk_def_parent opts = %+v, want EngineDocument with OrderedPrimaryKeyIDs=true", opts)
		}
		childCol, err := env.mgr.OpenCollection("fk_def_child")
		if err != nil {
			t.Fatalf("OpenCollection(fk_def_child): %v", err)
		}
		if got := childCol.Meta().Options.Engine; got != collections.EngineRow {
			t.Fatalf("fk_def_child Engine = %q, want %q", got, collections.EngineRow)
		}

		// Valid parent + child insert succeeds.
		if res := c.simpleQuery(`INSERT INTO fk_def_parent (id) VALUES (1)`); res.err != nil {
			t.Fatalf("INSERT parent: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO fk_def_child (id, pid) VALUES (10, 1)`); res.err != nil {
			t.Fatalf("INSERT valid child: %v", res.err)
		}

		// Missing parent insert fails with SQLSTATE 23503.
		if res := c.simpleQuery(`INSERT INTO fk_def_child (id, pid) VALUES (11, 999)`); res.err == nil || res.err.Code != "23503" {
			t.Fatalf("expected 23503 for missing parent INSERT, got %+v", res)
		}

		// DELETE parent while referenced fails with SQLSTATE 23503 (both plain and RETURNING).
		if res := c.simpleQuery(`DELETE FROM fk_def_parent WHERE id = 1`); res.err == nil || res.err.Code != "23503" {
			t.Fatalf("expected 23503 for referenced parent DELETE, got %+v", res)
		}
		if res := c.simpleQuery(`DELETE FROM fk_def_parent WHERE id = 1 RETURNING id`); res.err == nil || res.err.Code != "23503" {
			t.Fatalf("expected 23503 for referenced parent DELETE RETURNING, got %+v", res)
		}

		// Non-PK UNIQUE column parent: UPDATE and ON CONFLICT DO UPDATE while referenced fail with 23503.
		if res := c.simpleQuery(`CREATE TABLE fk_def_parent_u (id BIGINT PRIMARY KEY, code TEXT UNIQUE)`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_def_parent_u: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE fk_def_child_u (id BIGINT PRIMARY KEY, pcode TEXT REFERENCES fk_def_parent_u(code))`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_def_child_u: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO fk_def_parent_u (id, code) VALUES (1, 'a')`); res.err != nil {
			t.Fatalf("INSERT fk_def_parent_u: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO fk_def_child_u (id, pcode) VALUES (10, 'a')`); res.err != nil {
			t.Fatalf("INSERT fk_def_child_u: %v", res.err)
		}
		if res := c.simpleQuery(`UPDATE fk_def_parent_u SET code = 'b' WHERE id = 1`); res.err == nil || res.err.Code != "23503" {
			t.Fatalf("expected 23503 for referenced parent UPDATE, got %+v", res)
		}
		if res := c.simpleQuery(`INSERT INTO fk_def_parent_u (id, code) VALUES (1, 'c') ON CONFLICT (id) DO UPDATE SET code = 'c'`); res.err == nil || res.err.Code != "23503" {
			t.Fatalf("expected 23503 for referenced parent ON CONFLICT DO UPDATE, got %+v", res)
		}

		// ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY referencing document parent works.
		if res := c.simpleQuery(`CREATE TABLE fk_def_late (id BIGINT PRIMARY KEY, pid BIGINT NOT NULL) ENGINE = row`); res.err != nil {
			t.Fatalf("CREATE TABLE fk_def_late: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO fk_def_late (id, pid) VALUES (1, 1)`); res.err != nil {
			t.Fatalf("INSERT fk_def_late: %v", res.err)
		}
		if res := c.simpleQuery(`ALTER TABLE fk_def_late ADD CONSTRAINT fk_def_late_pid FOREIGN KEY (pid) REFERENCES fk_def_parent(id)`); res.err != nil {
			t.Fatalf("ALTER TABLE ADD FOREIGN KEY: %v", res.err)
		}
		if res := c.simpleQuery(`INSERT INTO fk_def_late (id, pid) VALUES (2, 999)`); res.err == nil || res.err.Code != "23503" {
			t.Fatalf("expected 23503 after ALTER TABLE ADD FOREIGN KEY, got %+v", res)
		}
	})

	t.Run("like_source_default_document_table", func(t *testing.T) {
		env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
		c := dialPG(t, "tcp", env.addr, false)
		defer c.close()

		if res := c.simpleQuery(`CREATE TABLE like_def_src (id BIGINT PRIMARY KEY, val BIGINT NOT NULL DEFAULT 7)`); res.err != nil {
			t.Fatalf("CREATE TABLE like_def_src: %v", res.err)
		}
		if res := c.simpleQuery(`CREATE TABLE like_def_copy (LIKE like_def_src INCLUDING ALL)`); res.err != nil {
			t.Fatalf("CREATE TABLE like_def_copy: %v", res.err)
		}

		srcCol, err := env.mgr.OpenCollection("like_def_src")
		if err != nil {
			t.Fatalf("OpenCollection(like_def_src): %v", err)
		}
		if opts := srcCol.Meta().Options; opts.Engine != collections.EngineDocument || opts.DocumentConstraints == nil || !opts.DocumentConstraints.OrderedPrimaryKeyIDs {
			t.Fatalf("like_def_src opts = %+v, want EngineDocument with OrderedPrimaryKeyIDs=true", opts)
		}

		copyCol, err := env.mgr.OpenCollection("like_def_copy")
		if err != nil {
			t.Fatalf("OpenCollection(like_def_copy): %v", err)
		}
		copyOpts := copyCol.Meta().Options
		if copyOpts.Engine != collections.EngineRow {
			t.Fatalf("like_def_copy Engine = %q, want %q", copyOpts.Engine, collections.EngineRow)
		}
		if copyOpts.RowSchema == nil || !copyOpts.RowSchema.OrderedPrimaryKeyIDs || len(copyOpts.RowSchema.Columns) != 2 {
			t.Fatalf("like_def_copy RowSchema = %+v, want 2 columns with OrderedPrimaryKeyIDs=true", copyOpts.RowSchema)
		}

		// Verify copied DEFAULT (7) and PRIMARY KEY work.
		if res := c.simpleQuery(`INSERT INTO like_def_copy (id) VALUES (1)`); res.err != nil {
			t.Fatalf("INSERT like_def_copy: %v", res.err)
		}
		if res := c.simpleQuery(`SELECT id, val FROM like_def_copy WHERE id = 1`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "7" {
			t.Fatalf("SELECT like_def_copy: got %+v, want (1, 7)", res)
		}
		if res := c.simpleQuery(`INSERT INTO like_def_copy (id) VALUES (1)`); res.err == nil {
			t.Fatalf("expected duplicate PK insert into like_def_copy to fail, got nil error")
		}
	})
}

func TestPGWire_DefaultEngineAutoAndEmpty(t *testing.T) {
	for _, eng := range []string{"auto", ""} {
		name := eng
		if name == "" {
			name = "empty"
		}
		t.Run(name, func(t *testing.T) {
			env := startNativeTestServer(t, Config{DefaultEngine: eng, DefaultFormat: collections.DocumentFormatJSON})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			if res := c.simpleQuery(`CREATE TABLE auto_typed (id BIGINT PRIMARY KEY, value BIGINT DEFAULT 0)`); res.err != nil {
				t.Fatalf("CREATE TABLE auto_typed: %v", res.err)
			}
			if res := c.simpleQuery(`ALTER TABLE auto_typed ADD CONSTRAINT auto_typed_val_chk CHECK (value >= 0)`); res.err != nil {
				t.Fatalf("ALTER TABLE auto_typed ADD CHECK: %v", res.err)
			}
			if res := c.simpleQuery(`INSERT INTO auto_typed (id) VALUES (1)`); res.err != nil {
				t.Fatalf("INSERT auto_typed: %v", res.err)
			}
			if res := c.simpleQuery(`SELECT value FROM auto_typed WHERE id = 1`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
				t.Fatalf("SELECT auto_typed: got %+v, want 0", res)
			}
			if res := c.simpleQuery(`INSERT INTO auto_typed (id, value) VALUES (2, -1)`); res.err == nil {
				t.Fatalf("expected CHECK violation on auto_typed, got nil error")
			}
			typedCol, err := env.mgr.OpenCollection("auto_typed")
			if err != nil {
				t.Fatalf("OpenCollection(auto_typed): %v", err)
			}
			if opts := typedCol.Meta().Options; opts.Engine != collections.EngineRow || opts.RowSchema == nil {
				t.Fatalf("auto_typed opts = %+v, want EngineRow with RowSchema", opts)
			}

			if res := c.simpleQuery(`CREATE TABLE auto_docs ()`); res.err != nil {
				t.Fatalf("CREATE TABLE auto_docs: %v", res.err)
			}
			docCol, err := env.mgr.OpenCollection("auto_docs")
			if err != nil {
				t.Fatalf("OpenCollection(auto_docs): %v", err)
			}
			if opts := docCol.Meta().Options; opts.Engine != collections.EngineDocument || opts.RowSchema != nil {
				t.Fatalf("auto_docs opts = %+v, want EngineDocument with nil RowSchema", opts)
			}
		})
	}
}

func TestPGWire_DefaultEngineDocument_CTASFormat(t *testing.T) {
	for _, tc := range []struct {
		name string
		fmt  collections.DocumentFormat
	}{
		{"json", collections.DocumentFormatJSON},
		{"bson", collections.DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: tc.fmt})
			c := dialPG(t, "tcp", env.addr, false)
			defer c.close()

			if res := c.simpleQuery(`CREATE TABLE ctas_plain AS SELECT 1 AS n`); res.err != nil {
				t.Fatalf("CREATE TABLE ctas_plain AS SELECT: %v", res.err)
			}
			col, err := env.mgr.OpenCollection("ctas_plain")
			if err != nil {
				t.Fatalf("OpenCollection(ctas_plain): %v", err)
			}
			opts := col.Meta().Options
			if opts.Engine != collections.EngineDocument {
				t.Fatalf("ctas_plain Engine = %q, want %q", opts.Engine, collections.EngineDocument)
			}
			if opts.DocumentFormat != tc.fmt {
				t.Fatalf("ctas_plain DocumentFormat = %q, want %q", opts.DocumentFormat, tc.fmt)
			}
		})
	}

	// BYTEA projection under DefaultFormat=json must still auto-select bson.
	env := startTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatJSON})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	if res := c.simpleQuery(`CREATE TABLE ctas_bin_src (id BIGINT PRIMARY KEY, payload BYTEA NOT NULL) ENGINE = row`); res.err != nil {
		t.Fatalf("CREATE TABLE ctas_bin_src: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO ctas_bin_src (id, payload) VALUES (1, '\x010203')`); res.err != nil {
		t.Fatalf("INSERT ctas_bin_src: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE ctas_bin_doc AS SELECT id, payload FROM ctas_bin_src`); res.err != nil {
		t.Fatalf("CREATE TABLE ctas_bin_doc AS SELECT: %v", res.err)
	}
	col, err := env.mgr.OpenCollection("ctas_bin_doc")
	if err != nil {
		t.Fatalf("OpenCollection(ctas_bin_doc): %v", err)
	}
	if opts := col.Meta().Options; opts.Engine != collections.EngineDocument || opts.DocumentFormat != collections.DocumentFormatBSON {
		t.Fatalf("ctas_bin_doc opts = %+v, want EngineDocument + DocumentFormatBSON", opts)
	}
}

func TestPGWire_DefaultEngineDocument_TypedCopy(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "document", DefaultFormat: collections.DocumentFormatTemplateV1})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE doc_cp (id BIGINT PRIMARY KEY, name TEXT NOT NULL, score BIGINT NOT NULL DEFAULT 7, email TEXT UNIQUE)`); res.err != nil {
		t.Fatalf("CREATE TABLE doc_cp: %v", res.err)
	}
	col, err := env.mgr.OpenCollection("doc_cp")
	if err != nil {
		t.Fatalf("OpenCollection(doc_cp): %v", err)
	}
	if opts := col.Meta().Options; opts.Engine != collections.EngineDocument || opts.RowSchema != nil || opts.DocumentConstraints == nil {
		t.Fatalf("doc_cp opts = %+v, want EngineDocument with DocumentConstraints and nil RowSchema", opts)
	}

	// 1. Autocommit text COPY without column list.
	tag, pgErr, state := runCopyIn(t, c, `COPY doc_cp FROM STDIN (FORMAT text)`, []byte("1\talice\t10\ta@example.com\n2\tbob\t20\tb@example.com\n"))
	if pgErr != nil || tag != "COPY 2" || state != 'I' {
		t.Fatalf("autocommit text COPY: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	// 2. Autocommit text COPY omitting DEFAULT column.
	tag, pgErr, state = runCopyIn(t, c, `COPY doc_cp (id, name, email) FROM STDIN (FORMAT text)`, []byte("3\tcarol\tc@example.com\n"))
	if pgErr != nil || tag != "COPY 1" || state != 'I' {
		t.Fatalf("autocommit default-col text COPY: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	// 3. Autocommit binary COPY without column list (id, name, score, email).
	buildBinRow := func(id int64, name string, score int64, email string) []byte {
		var buf bytes.Buffer
		buf.WriteString("PGCOPY\n\xff\r\n\x00")
		buf.Write([]byte{0, 0, 0, 0, 0, 0, 0, 0})
		writeInt16 := func(v int16) { buf.Write([]byte{byte(v >> 8), byte(v)}) }
		writeInt32 := func(v int32) { buf.Write([]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)}) }
		writeInt64 := func(v int64) {
			for s := 56; s >= 0; s -= 8 {
				buf.WriteByte(byte(v >> s))
			}
		}
		writeInt16(4)
		writeInt32(8)
		writeInt64(id)
		writeInt32(int32(len(name)))
		buf.WriteString(name)
		writeInt32(8)
		writeInt64(score)
		writeInt32(int32(len(email)))
		buf.WriteString(email)
		writeInt16(-1)
		return buf.Bytes()
	}
	tag, pgErr, state = runCopyIn(t, c, `COPY doc_cp FROM STDIN (FORMAT binary)`, buildBinRow(4, "dave", 40, "d@example.com"))
	if pgErr != nil || tag != "COPY 1" || state != 'I' {
		t.Fatalf("autocommit binary COPY: tag=%q err=%v state=%q", tag, pgErr, state)
	}

	// 4. Explicit BEGIN transaction text COPY without column list (direct-session path).
	if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN for text COPY: %+v", res)
	}
	tag, pgErr, state = runCopyIn(t, c, `COPY doc_cp FROM STDIN (FORMAT text)`, []byte("5\teve\t50\te@example.com\n"))
	if pgErr != nil || tag != "COPY 1" || state != 'T' {
		t.Fatalf("tx text COPY: tag=%q err=%v state=%q", tag, pgErr, state)
	}
	// Explicit BEGIN omitting DEFAULT column.
	tag, pgErr, state = runCopyIn(t, c, `COPY doc_cp (id, name, email) FROM STDIN (FORMAT text)`, []byte("6\tfrank\tf@example.com\n"))
	if pgErr != nil || tag != "COPY 1" || state != 'T' {
		t.Fatalf("tx default-col text COPY: tag=%q err=%v state=%q", tag, pgErr, state)
	}
	if res := c.simpleQuery("COMMIT"); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT after tx text COPY: %+v", res)
	}

	// 5. Explicit BEGIN transaction binary COPY (direct-session path).
	if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
		t.Fatalf("BEGIN for binary COPY: %+v", res)
	}
	tag, pgErr, state = runCopyIn(t, c, `COPY doc_cp (id, name, score, email) FROM STDIN (FORMAT binary)`, buildBinRow(7, "grace", 70, "g@example.com"))
	if pgErr != nil || tag != "COPY 1" || state != 'T' {
		t.Fatalf("tx binary COPY: tag=%q err=%v state=%q", tag, pgErr, state)
	}
	if res := c.simpleQuery("COMMIT"); res.err != nil || res.state != 'I' {
		t.Fatalf("COMMIT after tx binary COPY: %+v", res)
	}

	// 6. Constraint enforcement: NOT NULL, PK, UNIQUE, and type decoding (both autocommit and tx).
	for _, tc := range []struct {
		name    string
		inTx    bool
		payload string
		code    string
	}{
		{"autocommit_not_null", false, "10\t\\N\t1\tnn@example.com\n", SQLStateNotNullViolation},
		{"autocommit_dup_pk", false, "1\tdup\t1\tdup1@example.com\n", SQLStateUniqueViolation},
		{"autocommit_dup_unique", false, "11\tdup\t1\ta@example.com\n", SQLStateUniqueViolation},
		{"autocommit_bad_int", false, "nope\tbad\t1\tbad@example.com\n", SQLStateInvalidTextRepr},
		{"tx_not_null", true, "12\t\\N\t1\tnn2@example.com\n", SQLStateNotNullViolation},
		{"tx_dup_pk", true, "1\tdup\t1\tdup2@example.com\n", SQLStateUniqueViolation},
		{"tx_dup_unique", true, "13\tdup\t1\ta@example.com\n", SQLStateUniqueViolation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.inTx {
				if res := c.simpleQuery("BEGIN"); res.err != nil || res.state != 'T' {
					t.Fatalf("BEGIN: %+v", res)
				}
			}
			_, pgErr, copyState := runCopyIn(t, c, `COPY doc_cp FROM STDIN (FORMAT text)`, []byte(tc.payload))
			if tc.inTx {
				if pgErr == nil && copyState == 'T' {
					// Secondary UNIQUE constraints may be checked at COMMIT time in explicit transactions.
					res := c.simpleQuery("COMMIT")
					pgErr = res.err
				} else {
					if res := c.simpleQuery("ROLLBACK"); res.err != nil || res.state != 'I' {
						t.Fatalf("ROLLBACK: %+v", res)
					}
				}
			}
			if pgErr == nil || pgErr.Code != tc.code {
				t.Fatalf("%s: got err=%v, want SQLSTATE %s", tc.name, pgErr, tc.code)
			}
		})
	}

	res := c.simpleQuery(`SELECT id, name, score, email FROM doc_cp ORDER BY id ASC`)
	if res.err != nil || len(res.rows) != 7 {
		t.Fatalf("SELECT doc_cp: %+v", res)
	}
	wantRows := [][4]string{
		{"1", "alice", "10", "a@example.com"},
		{"2", "bob", "20", "b@example.com"},
		{"3", "carol", "7", "c@example.com"},
		{"4", "dave", "40", "d@example.com"},
		{"5", "eve", "50", "e@example.com"},
		{"6", "frank", "7", "f@example.com"},
		{"7", "grace", "70", "g@example.com"},
	}
	for i, w := range wantRows {
		if string(res.rows[i][0]) != w[0] || string(res.rows[i][1]) != w[1] || string(res.rows[i][2]) != w[2] || string(res.rows[i][3]) != w[3] {
			t.Fatalf("row %d = (%q, %q, %q, %q), want %+v", i, string(res.rows[i][0]), string(res.rows[i][1]), string(res.rows[i][2]), string(res.rows[i][3]), w)
		}
	}
}
