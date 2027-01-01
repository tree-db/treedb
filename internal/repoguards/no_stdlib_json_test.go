package repoguards

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// TestEncodingJSONImportRatchet enforces a fail-closed AST ratchet on stdlib
// "encoding/json" imports in non-test Go files under engine/, collections/,
// sql/, and protocol/.
//
// Only the reflection-based "encoding/json" package is ratcheted; low-level
// zero-reflection "encoding/json/jsontext" is explicitly permitted so hot-path
// callers can migrate off "encoding/json" without tripping this guard.
//
// Every currently importing file must appear in exactly one of
// coldPathAllowlist or hotPathDebt with a brief justification. Both new
// unallowlisted imports and stale entries (files that no longer import
// "encoding/json") fail closed so debt strictly shrinks over time.
func TestEncodingJSONImportRatchet(t *testing.T) {
	t.Parallel()

	root := repoRoot(t)
	roots := []string{"engine", "collections", "sql", "protocol"}

	// Cold-path callers: DDL, manifests, config, backup/PITR, recovery,
	// diagnostics, HTTP control-plane payloads, conformance helpers, and
	// non-hot-path adapters awaiting later triage.
	coldPathAllowlist := map[string]string{
		// engine/ (10)
		"engine/caching/vlog_generation_state.go":     "persisted value-log generation state JSON",
		"engine/db/format_config.go":                  "persisted DB format config JSON with integrity digest",
		"engine/db/leaf_generation_manifest.go":       "leaf-generation manifest serialization",
		"engine/db/leaf_generation_manifest_store.go": "leaf-generation manifest deserialization",
		"engine/db/pitr_backup.go":                    "PITR backup archive manifest export/restore",
		"engine/db/primary_joint_swap_v6.go":          "persisted primary joint swap decision record",
		"engine/db/vlog_health.go":                    "persisted value-log health state snapshot",
		"engine/kv/external_recovery.go":              "external recovery metadata and cut manifest decode",
		"engine/kv/external_recovery_transfer.go":     "checkpoint export/install metadata JSON",
		"engine/mvcc/mvcctest/conformance.go":         "MVCC conformance golden-vector test helper",

		// collections/ (44)
		"collections/api.go":                                  "collection metadata and column-sidecar command WAL JSON",
		"collections/change_stream.go":                        "persisted change-stream event envelope JSON",
		"collections/chunking/chunking.go":                    "chunk child metadata parser",
		"collections/column_graph_api.go":                     "column graph API MarshalJSON/UnmarshalJSON",
		"collections/column_graph_partition_live_persist.go":  "vector index native snapshot persistence metadata",
		"collections/column_physical_asset.go":                "column physical asset JSON extraction and validation",
		"collections/column_retained_payload_audit.go":        "retained payload audit shape inspection",
		"collections/column_store_wire_v1.go":                 "column store wire config JSON codec",
		"collections/command_wal.go":                          "catalog create-collection command WAL payload decode",
		"collections/command_wal_catalog_index.go":            "catalog index mutation command WAL payload JSON",
		"collections/covering_helpers.go":                     "template v1 distinct-value extraction helper",
		"collections/dense_numeric_vector.go":                 "dense numeric vector json.Number encoding helper",
		"collections/document_chunking.go":                    "document chunk plan JSON builder",
		"collections/document_mutation_positional.go":         "positional document mutation JSON filter helper",
		"collections/embedding/openai_compat.go":              "OpenAI-compatible HTTP embedding client payload JSON",
		"collections/ingest_parquet.go":                       "Parquet leaf JSON validity check and formatting",
		"collections/native_json_txn.go":                      "native JSON txn rebase validity check",
		"collections/native_source_import_v2.go":              "vector partition source import chunk metadata",
		"collections/native_text_analysis.go":                 "native text analysis nested document extraction",
		"collections/native_text_plan.go":                     "native text nested json.Decoder byte charge type",
		"collections/planner.go":                              "ordered JSON index key extraction helper",
		"collections/prepared_system_meta_json.go":            "prepared column published metadata JSON",
		"collections/rls.go":                                  "RLS tenant/policy JSON extraction helpers",
		"collections/row_field_projector.go":                  "row field projector json.Valid check",
		"collections/row_schema.go":                           "row schema JSON value validation and encoding",
		"collections/scalar_primitive.go":                     "json.Number scalar conversion helper",
		"collections/secondary_index_codec.go":                "secondary index key component json.Number handling",
		"collections/secondary_index_filter.go":               "secondary index partial filter JSON decode/match",
		"collections/template_v1.go":                          "template v1 JSON scalar/number encoding helpers",
		"collections/template_v1_patch.go":                    "template v1 patch op JSON validation and encoding",
		"collections/text_backfill.go":                        "text index backfill document JSON decode",
		"collections/txn_mvcc.go":                             "collection/catalog schema fingerprint JSON",
		"collections/typed_bulk_insert.go":                    "minimal retained ID JSON batch construction",
		"collections/typed_column_adapter.go":                 "typed column packed vector json.Number conversion",
		"collections/typed_metadata.go":                       "typed metadata update request JSON decode/validation",
		"collections/vector_partition_directory_page_v2.go":   "vector partition directory page v2 JSON codec",
		"collections/vector_partition_directory_writer_v2.go": "vector partition directory v2 writer JSON",
		"collections/vector_partition_live_document_v1.go":    "vector partition live json.Number equality check",
		"collections/vector_partition_manifest.go":            "vector partition manifest JSON codec and digest",
		"collections/vector_partition_paged_root_v2.go":       "vector partition paged root v2 JSON codec",
		"collections/vector_partition_prepare_v1.go":          "vector partition prepare completion metadata",
		"collections/vector_partition_source_import_v2.go":    "vector partition source import schema JSON codec",
		"collections/vector_partition_split_insert_v1.go":     "vector partition split-insert state/publication JSON",
		"collections/vector_search.go":                        "vector search config MarshalJSON/UnmarshalJSON",

		// protocol/ (11)
		"protocol/documentservice/diagnostics.go":              "HTTP diagnostics snapshot endpoint payload",
		"protocol/documentservice/filter.go":                   "filter json.Number conversion helper",
		"protocol/documentservice/http.go":                     "HTTP control-plane JSON decode/write helpers",
		"protocol/documentservice/http_vector_index_decode.go": "HTTP vector search request JSON decoder",
		"protocol/documentservice/scalar_filter.go":            "scalar filter json.Number conversion helper",
		"protocol/documentservice/typed_metadata.go":           "typed metadata update request shape validation",
		"protocol/mongo_gateway/auth_catalog.go":               "SCRAM/auth catalog persistence JSON",
		"protocol/mongo_gateway/authorization.go":              "user/authorization record persistence JSON",
		"protocol/mongo_gateway/capability_manifest.go":        "capability manifest identity JSON",
		"protocol/nativewire/metadata.go":                      "index definition metadata wire JSON codec",
		"protocol/nativewire/typed_metadata.go":                "typed metadata update wire JSON decoder",

		// sql/ (34)
		"sql/array_cols.go":           "array column JSON leaf validation and encoding",
		"sql/comment_on.go":           "COMMENT ON catalog metadata JSON",
		"sql/compiler.go":             "float32 vector literal JSON parse during compile",
		"sql/ddl.go":                  "DDL catalog/compression metadata and JSON helpers",
		"sql/ddl_orderby.go":          "SHOW CREATE user-type metadata decode",
		"sql/direct_session.go":       "direct session text formatting and distinct key JSON",
		"sql/doc_constraints.go":      "document constraint JSON field checks and encoding",
		"sql/domain_ddl_w7.go":        "DOMAIN/ENUM DDL catalog JSON",
		"sql/driver.go":               "SQL driver row value JSON marshaling",
		"sql/explain_dml_w7.go":       "EXPLAIN DML JSON formatter",
		"sql/functions_ddl.go":        "CREATE/DROP FUNCTION catalog JSON",
		"sql/generated_cols_w7.go":    "generated column tuple JSON decode",
		"sql/lateral_w7.go":           "LATERAL JSON table-function evaluation",
		"sql/matview_ddl_w7.go":       "MATERIALIZED VIEW catalog JSON",
		"sql/on_conflict.go":          "INSERT ON CONFLICT document JSON decode/encode",
		"sql/partition.go":            "partition catalog metadata JSON",
		"sql/pg_catalog.go":           "pg_catalog view name metadata decode",
		"sql/pg_catalog_funcs.go":     "pg_catalog JSONB formatting helpers",
		"sql/pg_populate_record.go":   "json_populate_record base JSON validity check",
		"sql/pg_table_funcs_w6.go":    "JSON table-function decoder helpers",
		"sql/pg_viewdef.go":           "view definition catalog record JSON",
		"sql/query_ready_dispatch.go": "query-ready dispatch schema/param metadata JSON",
		"sql/roles.go":                "role/OID catalog metadata JSON",
		"sql/row_schema_encode.go":    "row schema JSON encoding helpers",
		"sql/rows.go":                 "SQL rows document value JSON formatting",
		"sql/schema_ddl_w7.go":        "CREATE SCHEMA / search_path catalog JSON",
		"sql/sqljson.go":              "SQL/JSON typed expression metadata JSON",
		"sql/subquery.go":             "subquery/unnest JSON value decoding",
		"sql/triggers_ddl_w7.go":      "CREATE/DROP TRIGGER catalog JSON",
		"sql/txn.go":                  "SQL transaction JSON field extraction",
		"sql/txn_ddl.go":              "DDL transaction commit catalog JSON",
		"sql/types_ddl.go":            "CREATE/DROP TYPE catalog JSON",
		"sql/values_source_w7.go":     "VALUES JSON string validation and encoding",
		"sql/vector_bulk_insert.go":   "bulk vector insert metadata JSON marshaling",
	}

	// Known hot-path importers awaiting migration off stdlib "encoding/json"
	// (e.g. to encoding/json/jsontext or custom codecs).
	hotPathDebt := map[string]string{
		// collections/ (6)
		"collections/column_reconstruction.go":           "hot-path column payload JSON reconstruction",
		"collections/column_retained_semantic_stream.go": "hot-path retained semantic stream JSON encode/decode",
		"collections/document_ingestion.go":              "hot-path document ingestion JSON mutation/encoding",
		"collections/document_mutation_json.go":          "hot-path general JSON document mutation engine",
		"collections/ingest_files.go":                    "hot-path bulk file JSON/JSONL ingest validation",
		"collections/migration_jsonl.go":                 "hot-path JSONL export/import streaming codec",

		// protocol/ (7)
		"protocol/documentservice/rag_routes.go":     "hot-path dense vector search result JSON marshaling",
		"protocol/documentservice/service.go":        "hot-path document write marshal and stored doc decode",
		"protocol/documentservice/typed_input.go":    "hot-path per-document retained JSON marshaling",
		"protocol/nativewire/dense_vector_search.go": "hot-path dense v3 result JSON decoding",
		"protocol/nativewire/mutate_combiner.go":     "hot-path per-mutation JSON validation/batching",
		"protocol/pgwire/codec.go":                   "hot-path pgwire per-row/value JSON codec",
		"protocol/pgwire/copy.go":                    "hot-path pgwire COPY document/JSON ingest",

		// sql/ (2)
		"sql/dml.go":       "hot-path DML flat JSON scan/splice/patch",
		"sql/returning.go": "hot-path RETURNING virtual doc JSON decode/marshal",
	}

	var duplicates []string
	for rel, reason := range hotPathDebt {
		if strings.TrimSpace(reason) == "" {
			t.Fatalf("hotPathDebt entry %q must include a brief justification", rel)
		}
		if _, ok := coldPathAllowlist[rel]; ok {
			duplicates = append(duplicates, rel)
		}
	}
	for rel, reason := range coldPathAllowlist {
		if strings.TrimSpace(reason) == "" {
			t.Fatalf("coldPathAllowlist entry %q must include a brief justification", rel)
		}
	}
	if len(duplicates) > 0 {
		sort.Strings(duplicates)
		t.Fatalf("files listed in both coldPathAllowlist and hotPathDebt: %v", duplicates)
	}

	seenCold := make(map[string]bool, len(coldPathAllowlist))
	seenHot := make(map[string]bool, len(hotPathDebt))

	fset := token.NewFileSet()
	var violations []string
	var filesChecked int

	for _, relRoot := range roots {
		absRoot := filepath.Join(root, relRoot)
		err := filepath.WalkDir(absRoot, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() {
				name := d.Name()
				if name == ".git" || name == "vendor" || name == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			name := d.Name()
			if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return nil
			}
			f, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if parseErr != nil {
				t.Errorf("parse %s: %v", path, parseErr)
				return nil
			}
			filesChecked++
			importsEncodingJSON := false
			for _, imp := range f.Imports {
				importPath, unquoteErr := strconv.Unquote(imp.Path.Value)
				if unquoteErr != nil {
					continue
				}
				if importPath == "encoding/json" {
					importsEncodingJSON = true
					break
				}
			}
			if !importsEncodingJSON {
				return nil
			}
			rel, relErr := filepath.Rel(root, path)
			if relErr != nil {
				rel = path
			}
			relSlash := filepath.ToSlash(rel)
			if _, ok := coldPathAllowlist[relSlash]; ok {
				seenCold[relSlash] = true
			} else if _, ok := hotPathDebt[relSlash]; ok {
				seenHot[relSlash] = true
			} else {
				violations = append(violations, relSlash)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", absRoot, err)
		}
	}

	if filesChecked == 0 {
		t.Fatalf("expected to inspect production Go files under %v, checked 0", roots)
	}
	if len(violations) > 0 {
		sort.Strings(violations)
		t.Fatalf("new stdlib \"encoding/json\" import(s) under %v (migrate to encoding/json/jsontext or justify in coldPathAllowlist): %v", roots, violations)
	}

	var staleCold []string
	for rel := range coldPathAllowlist {
		if !seenCold[rel] {
			staleCold = append(staleCold, rel)
		}
	}
	var staleHot []string
	for rel := range hotPathDebt {
		if !seenHot[rel] {
			staleHot = append(staleHot, rel)
		}
	}
	if len(staleCold) > 0 || len(staleHot) > 0 {
		sort.Strings(staleCold)
		sort.Strings(staleHot)
		t.Fatalf("stale stdlib \"encoding/json\" ratchet entries (no longer import \"encoding/json\"): coldPathAllowlist=%v hotPathDebt=%v", staleCold, staleHot)
	}
}
