package pgwire

import (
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
			name:    "merge_empty_with",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH ()`,
			wantSub: "WITH (document_format = 'json')",
			notSub:  "document_format = 'json',",
		},
		{
			name:    "preserve_explicit_document_format",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (document_format = 'bson')`,
			wantSub: "WITH (document_format = 'bson')",
			notSub:  "'json'",
		},
		{
			name:      "preserve_explicit_row_with_options",
			in:        `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'balanced') ENGINE = row`,
			wantExact: `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'balanced') ENGINE = row`,
		},
		{
			name:    "ctas_injects_before_as",
			in:      `CREATE TABLE t AS SELECT 1`,
			wantSub: "\n ENGINE = document WITH (document_format = 'json') AS SELECT 1",
		},
		{
			name:    "value_named_document_format_not_confused_with_key",
			in:      `CREATE TABLE t (id BIGINT PRIMARY KEY) WITH (compression_profile = 'document_format')`,
			wantSub: "WITH (document_format = 'json', compression_profile = 'document_format')",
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
