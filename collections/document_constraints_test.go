package collections

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDocumentConstraintsToRowColumnDef(t *testing.T) {
	notNullCol := DocumentColumnConstraint{
		Name:          "user_id",
		Type:          RowColInt64,
		DeclaredType:  "BIGINT",
		FoldName:      true,
		NotNull:       true,
		PrimaryKey:    true,
		AutoIncrement: true,
		DefaultExpr:   "",
	}
	got := notNullCol.ToRowColumnDef()
	want := RowColumnDef{
		Name:          "user_id",
		Type:          RowColInt64,
		DeclaredType:  "BIGINT",
		FoldName:      true,
		Nullable:      false,
		PrimaryKey:    true,
		AutoIncrement: true,
		DefaultExpr:   "",
	}
	if got != want {
		t.Fatalf("ToRowColumnDef(notNull) = %+v, want %+v", got, want)
	}

	nullableCol := DocumentColumnConstraint{
		Name:         "bio",
		Type:         RowColString,
		DeclaredType: "TEXT",
		DefaultExpr:  "'none'",
	}
	gotNullable := nullableCol.ToRowColumnDef()
	wantNullable := RowColumnDef{
		Name:         "bio",
		Type:         RowColString,
		DeclaredType: "TEXT",
		Nullable:     true,
		DefaultExpr:  "'none'",
	}
	if gotNullable != wantNullable {
		t.Fatalf("ToRowColumnDef(nullable) = %+v, want %+v", gotNullable, wantNullable)
	}
}

func TestDocumentConstraintsValidation(t *testing.T) {
	if err := ValidateDocumentConstraints(nil); err != nil {
		t.Fatalf("ValidateDocumentConstraints(nil): %v", err)
	}

	validCases := []struct {
		name string
		dc   *DocumentConstraints
	}{
		{
			name: "all_types_with_defaults",
			dc: &DocumentConstraints{
				Columns: []DocumentColumnConstraint{
					{Name: "id", Type: RowColInt64, NotNull: true, PrimaryKey: true, AutoIncrement: true},
					{Name: "u", Type: RowColUint64, NotNull: true, AutoIncrement: true},
					{Name: "f", Type: RowColFloat64, DefaultExpr: "1.5"},
					{Name: "b", Type: RowColBool, NotNull: true, DefaultExpr: "true"},
					{Name: "s", Type: RowColString, FoldName: true, DeclaredType: "VARCHAR(32)"},
					{Name: "raw", Type: RowColBytes},
					{Name: "doc", Type: RowColJSON},
					{Name: "vec", Type: RowColFloat32Vector},
				},
				OrderedPrimaryKeyIDs: true,
			},
		},
		{
			name: "ordered_pk_uint64",
			dc: &DocumentConstraints{
				Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColUint64, NotNull: true, PrimaryKey: true}},
				OrderedPrimaryKeyIDs: true,
			},
		},
		{
			name: "ordered_pk_float64",
			dc: &DocumentConstraints{
				Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColFloat64, NotNull: true, PrimaryKey: true}},
				OrderedPrimaryKeyIDs: true,
			},
		},
		{
			name: "ordered_pk_bool",
			dc: &DocumentConstraints{
				Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColBool, NotNull: true, PrimaryKey: true}},
				OrderedPrimaryKeyIDs: true,
			},
		},
		{
			name: "ordered_pk_string",
			dc: &DocumentConstraints{
				Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColString, NotNull: true, PrimaryKey: true}},
				OrderedPrimaryKeyIDs: true,
			},
		},
		{
			name: "ordered_pk_bytes",
			dc: &DocumentConstraints{
				Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColBytes, NotNull: true, PrimaryKey: true}},
				OrderedPrimaryKeyIDs: true,
			},
		},
	}
	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if err := ValidateDocumentConstraints(tc.dc); err != nil {
				t.Fatalf("ValidateDocumentConstraints(%s) unexpected error: %v", tc.name, err)
			}
		})
	}

	invalidCases := []struct {
		name string
		dc   *DocumentConstraints
	}{
		{name: "empty_columns", dc: &DocumentConstraints{}},
		{name: "empty_col_name", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "", Type: RowColInt64}}}},
		{name: "invalid_utf8_col_name", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "a\xffb", Type: RowColInt64}}}},
		{name: "invalid_utf8_declared_type", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "a", Type: RowColInt64, DeclaredType: "INT\xff"}}}},
		{name: "invalid_utf8_default_expr", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "a", Type: RowColString, DefaultExpr: "'\xfe'"}}}},
		{name: "dot_in_col_name", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "a.b", Type: RowColInt64}}}},
		{name: "nul_in_col_name", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "a\x00b", Type: RowColInt64}}}},
		{name: "duplicate_col_name", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "id", Type: RowColInt64},
			{Name: "id", Type: RowColString},
		}}},
		{name: "invalid_type", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{{Name: "x", Type: RowColumnType("decimal128")}}}},
		{name: "multiple_primary_keys", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColInt64, NotNull: true, PrimaryKey: true},
			{Name: "b", Type: RowColInt64, NotNull: true, PrimaryKey: true},
		}}},
		{name: "nullable_primary_key", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColInt64, NotNull: false, PrimaryKey: true},
		}}},
		{name: "autoincrement_non_integer", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColString, NotNull: true, AutoIncrement: true},
		}}},
		{name: "autoincrement_float64", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColFloat64, NotNull: true, AutoIncrement: true},
		}}},
		{name: "autoincrement_nullable", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColInt64, NotNull: false, AutoIncrement: true},
		}}},
		{name: "whitespace_default_expr", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColString, DefaultExpr: "   "},
		}}},
		{name: "autoincrement_with_default", dc: &DocumentConstraints{Columns: []DocumentColumnConstraint{
			{Name: "a", Type: RowColInt64, NotNull: true, AutoIncrement: true, DefaultExpr: "1"},
		}}},
		{name: "ordered_pk_without_pk", dc: &DocumentConstraints{
			Columns:              []DocumentColumnConstraint{{Name: "a", Type: RowColInt64, NotNull: true}},
			OrderedPrimaryKeyIDs: true,
		}},
		{name: "reserved_col_id", dc: &DocumentConstraints{
			Columns: []DocumentColumnConstraint{{Name: "_id", Type: RowColString, NotNull: true, PrimaryKey: true}},
		}},
		{name: "reserved_col_doc", dc: &DocumentConstraints{
			Columns: []DocumentColumnConstraint{{Name: "_doc", Type: RowColInt64, NotNull: true}},
		}},
		{name: "reserved_col_score", dc: &DocumentConstraints{
			Columns: []DocumentColumnConstraint{{Name: "_score", Type: RowColFloat64}},
		}},
		{name: "ordered_pk_named_underscore_id", dc: &DocumentConstraints{
			Columns:              []DocumentColumnConstraint{{Name: "_id", Type: RowColInt64, NotNull: true, PrimaryKey: true}},
			OrderedPrimaryKeyIDs: true,
		}},
		{name: "ordered_pk_json_type", dc: &DocumentConstraints{
			Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColJSON, NotNull: true, PrimaryKey: true}},
			OrderedPrimaryKeyIDs: true,
		}},
		{name: "ordered_pk_vector_type", dc: &DocumentConstraints{
			Columns:              []DocumentColumnConstraint{{Name: "k", Type: RowColFloat32Vector, NotNull: true, PrimaryKey: true}},
			OrderedPrimaryKeyIDs: true,
		}},
	}
	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if err := ValidateDocumentConstraints(tc.dc); err == nil {
				t.Fatalf("ValidateDocumentConstraints(%s) succeeded, want error", tc.name)
			}
		})
	}
}

func TestDocumentConstraintsCopyAndEquality(t *testing.T) {
	if copyDocumentConstraints(nil) != nil {
		t.Fatal("copyDocumentConstraints(nil) != nil")
	}
	if !documentConstraintsEqual(nil, nil) {
		t.Fatal("documentConstraintsEqual(nil, nil) should be true")
	}

	orig := &DocumentConstraints{
		Columns: []DocumentColumnConstraint{
			{Name: "id", Type: RowColInt64, DeclaredType: "BIGINT", FoldName: false, NotNull: true, PrimaryKey: true, AutoIncrement: true},
			{Name: "tag", Type: RowColString, DeclaredType: "TEXT", FoldName: true, DefaultExpr: "'default'"},
		},
		OrderedPrimaryKeyIDs: true,
	}
	if documentConstraintsEqual(orig, nil) || documentConstraintsEqual(nil, orig) {
		t.Fatal("nil vs non-nil must not be equal")
	}

	clonedOpts := copyCollectionOptions(CollectionOptions{
		Engine:              EngineDocument,
		DocumentFormat:      DocumentFormatJSON,
		DocumentConstraints: orig,
	})
	if clonedOpts.DocumentConstraints == orig {
		t.Fatal("copyCollectionOptions returned aliased DocumentConstraints pointer")
	}
	if !documentConstraintsEqual(orig, clonedOpts.DocumentConstraints) {
		t.Fatalf("cloned constraints mismatch: got %+v want %+v", clonedOpts.DocumentConstraints, orig)
	}
	if !collectionOptionsEqual(CollectionOptions{DocumentConstraints: orig}, CollectionOptions{DocumentConstraints: clonedOpts.DocumentConstraints}) {
		t.Fatal("collectionOptionsEqual reported mismatch for equal DocumentConstraints")
	}

	// Mutate clone and verify isolation + inequality.
	clonedOpts.DocumentConstraints.Columns[0].Name = "mutated"
	if orig.Columns[0].Name != "id" {
		t.Fatal("mutating clone affected original DocumentConstraints")
	}
	if documentConstraintsEqual(orig, clonedOpts.DocumentConstraints) {
		t.Fatal("mutated Name should not compare equal")
	}
	if collectionOptionsEqual(CollectionOptions{DocumentConstraints: orig}, CollectionOptions{DocumentConstraints: clonedOpts.DocumentConstraints}) {
		t.Fatal("collectionOptionsEqual ignored DocumentConstraints difference")
	}

	mutations := []struct {
		name   string
		mutate func(dc *DocumentConstraints)
	}{
		{name: "ordered_pk", mutate: func(dc *DocumentConstraints) { dc.OrderedPrimaryKeyIDs = false }},
		{name: "col_count", mutate: func(dc *DocumentConstraints) { dc.Columns = dc.Columns[:1] }},
		{name: "type", mutate: func(dc *DocumentConstraints) { dc.Columns[1].Type = RowColBytes }},
		{name: "declared_type", mutate: func(dc *DocumentConstraints) { dc.Columns[1].DeclaredType = "VARCHAR" }},
		{name: "fold_name", mutate: func(dc *DocumentConstraints) { dc.Columns[1].FoldName = false }},
		{name: "not_null", mutate: func(dc *DocumentConstraints) { dc.Columns[1].NotNull = true }},
		{name: "primary_key", mutate: func(dc *DocumentConstraints) { dc.Columns[0].PrimaryKey = false }},
		{name: "auto_increment", mutate: func(dc *DocumentConstraints) { dc.Columns[0].AutoIncrement = false }},
		{name: "default_expr", mutate: func(dc *DocumentConstraints) { dc.Columns[1].DefaultExpr = "'other'" }},
	}
	for _, tc := range mutations {
		t.Run("diff/"+tc.name, func(t *testing.T) {
			cp := copyDocumentConstraints(orig)
			tc.mutate(cp)
			if documentConstraintsEqual(orig, cp) {
				t.Fatalf("documentConstraintsEqual ignored mutation %s", tc.name)
			}
		})
	}

	// Verify omitempty JSON behavior when nil.
	raw, err := json.Marshal(CollectionOptions{Engine: EngineDocument, DocumentFormat: DocumentFormatJSON})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(raw), "document_constraints") {
		t.Fatalf("nil DocumentConstraints should be omitted from JSON, got %s", string(raw))
	}
}

func TestDocumentConstraintsConflictsAndReopenPersistence(t *testing.T) {
	validDC := &DocumentConstraints{
		Columns: []DocumentColumnConstraint{
			{Name: "id", Type: RowColInt64, DeclaredType: "BIGSERIAL", NotNull: true, PrimaryKey: true, AutoIncrement: true},
			{Name: "name", Type: RowColString, DeclaredType: "TEXT", FoldName: true, NotNull: true},
			{Name: "status", Type: RowColString, DeclaredType: "TEXT", DefaultExpr: "'open'"},
		},
		OrderedPrimaryKeyIDs: true,
	}
	validRowSchema := &RowSchema{
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
		},
	}

	t.Run("conflicts", func(t *testing.T) {
		_, mgr := openRowSchemaTestDB(t)
		rejected := []struct {
			name string
			opts CollectionOptions
		}{
			{
				name: "combined_with_row_schema_on_document",
				opts: CollectionOptions{
					Engine:              EngineDocument,
					DocumentFormat:      DocumentFormatTemplateV1,
					RowSchema:           validRowSchema,
					DocumentConstraints: validDC,
				},
			},
			{
				name: "combined_with_row_schema_on_row",
				opts: CollectionOptions{
					Engine:              EngineRow,
					DocumentFormat:      DocumentFormatTemplateV1,
					RowSchema:           validRowSchema,
					DocumentConstraints: validDC,
				},
			},
			{
				name: "engine_row",
				opts: CollectionOptions{
					Engine:              EngineRow,
					DocumentFormat:      DocumentFormatTemplateV1,
					DocumentConstraints: validDC,
				},
			},
			{
				name: "engine_default",
				opts: CollectionOptions{
					Engine:              EngineDefault,
					DocumentFormat:      DocumentFormatJSON,
					DocumentConstraints: validDC,
				},
			},
			{
				name: "engine_column",
				opts: CollectionOptions{
					Engine:        EngineColumn,
					PrimaryLayout: PrimaryLayoutColumnShredded,
					ColumnStore: &ColumnStoreConfig{
						Enabled:         true,
						Columns:         []ColumnStoreColumn{{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64}},
						RetainedPayload: ColumnRetainedPayloadNone,
					},
					DocumentConstraints: validDC,
				},
			},
			{
				name: "engine_hybrid",
				opts: CollectionOptions{
					Engine:         EngineHybrid,
					DocumentFormat: DocumentFormatTemplateV1,
					ColumnSidecars: &ProjectedColumnSidecarsConfig{
						Columns: []ColumnStoreColumn{{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64}},
					},
					DocumentConstraints: validDC,
				},
			},
			{
				name: "engine_vector",
				opts: CollectionOptions{
					Engine:              EngineVector,
					DocumentConstraints: validDC,
				},
			},
		}
		for _, tc := range rejected {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := mgr.CreateCollection(&CollectionMeta{Name: "bad_" + tc.name, Options: tc.opts}); err == nil {
					t.Fatalf("CreateCollection(%s) succeeded, want error", tc.name)
				}
			})
		}

		// Dot, NUL, and invalid UTF-8 field names must be rejected across all 3 document formats.
		invalidUTF8Cases := []struct {
			suffix string
			col    DocumentColumnConstraint
		}{
			{suffix: "invalid_utf8_name_pair", col: DocumentColumnConstraint{Name: "a\xff", Type: RowColString}},
			{suffix: "invalid_utf8_declared_type", col: DocumentColumnConstraint{Name: "a", Type: RowColString, DeclaredType: "TEXT\xff"}},
			{suffix: "invalid_utf8_default_expr", col: DocumentColumnConstraint{Name: "a", Type: RowColString, DefaultExpr: "'\xfe'"}},
		}
		for _, format := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatJSON, DocumentFormatBSON} {
			for _, bad := range invalidUTF8Cases {
				name := "bad_utf8_" + string(format) + "_" + bad.suffix
				t.Run(name, func(t *testing.T) {
					_, err := mgr.CreateCollection(&CollectionMeta{
						Name: name,
						Options: CollectionOptions{
							Engine:         EngineDocument,
							DocumentFormat: format,
							DocumentConstraints: &DocumentConstraints{
								Columns: []DocumentColumnConstraint{bad.col},
							},
						},
					})
					if err == nil {
						t.Fatalf("CreateCollection(%s, %s) succeeded, want error", format, bad.suffix)
					}
				})
			}
			// Distinct invalid UTF-8 column names must fail before JSON persistence can fold both to U+FFFD.
			dupName := "bad_utf8_dup_" + string(format)
			t.Run(dupName, func(t *testing.T) {
				_, err := mgr.CreateCollection(&CollectionMeta{
					Name: dupName,
					Options: CollectionOptions{
						Engine:         EngineDocument,
						DocumentFormat: format,
						DocumentConstraints: &DocumentConstraints{
							Columns: []DocumentColumnConstraint{
								{Name: "\xff", Type: RowColString},
								{Name: "\xfe", Type: RowColString},
							},
						},
					},
				})
				if err == nil {
					t.Fatalf("CreateCollection(%s) with invalid UTF-8 names succeeded, want error", format)
				}
			})
			for _, badField := range []string{"nested.field", "bad\x00field"} {
				name := "bad_field_" + string(format)
				if strings.Contains(badField, ".") {
					name += "_dot"
				} else {
					name += "_nul"
				}
				t.Run(name, func(t *testing.T) {
					_, err := mgr.CreateCollection(&CollectionMeta{
						Name: name,
						Options: CollectionOptions{
							Engine:         EngineDocument,
							DocumentFormat: format,
							DocumentConstraints: &DocumentConstraints{
								Columns: []DocumentColumnConstraint{{Name: badField, Type: RowColString}},
							},
						},
					})
					if err == nil {
						t.Fatalf("CreateCollection(%s, %q) succeeded, want error", format, badField)
					}
				})
			}
		}
	})

	for _, format := range []DocumentFormat{DocumentFormatTemplateV1, DocumentFormatJSON, DocumentFormatBSON} {
		t.Run("persist/"+string(format), func(t *testing.T) {
			dir := t.TempDir()
			_, mgr1, closeDB1 := openRowSchemaTestDBAt(t, dir, 256)
			colName := "doc_constraints_" + strings.ReplaceAll(string(format), "-", "_")
			meta := &CollectionMeta{
				Name: colName,
				Options: CollectionOptions{
					Engine:              EngineDocument,
					DocumentFormat:      format,
					DocumentConstraints: copyDocumentConstraints(validDC),
				},
			}
			if _, err := mgr1.CreateCollection(meta); err != nil {
				_ = closeDB1()
				t.Fatalf("CreateCollection(%s): %v", colName, err)
			}
			// Idempotent CreateCollection with identical DocumentConstraints succeeds.
			if _, err := mgr1.CreateCollection(meta); err != nil {
				_ = closeDB1()
				t.Fatalf("idempotent CreateCollection(%s): %v", colName, err)
			}
			// Mismatched DocumentConstraints must fail closed.
			mismatchDC := copyDocumentConstraints(validDC)
			mismatchDC.Columns[2].DefaultExpr = "'closed'"
			if _, err := mgr1.CreateCollection(&CollectionMeta{
				Name: colName,
				Options: CollectionOptions{
					Engine:              EngineDocument,
					DocumentFormat:      format,
					DocumentConstraints: mismatchDC,
				},
			}); err == nil {
				_ = closeDB1()
				t.Fatalf("CreateCollection(%s) with mismatched DocumentConstraints succeeded, want error", colName)
			}
			if err := closeDB1(); err != nil {
				t.Fatalf("closeDB1: %v", err)
			}

			// Reopen and verify persistence.
			_, mgr2, closeDB2 := openRowSchemaTestDBAt(t, dir, 256)
			defer func() {
				_ = closeDB2()
			}()
			col, err := mgr2.OpenCollection(colName)
			if err != nil {
				t.Fatalf("OpenCollection(%s) after reopen: %v", colName, err)
			}
			gotMeta := col.Meta()
			if gotMeta.Options.Engine != EngineDocument {
				t.Fatalf("reopened Engine = %q, want %q", gotMeta.Options.Engine, EngineDocument)
			}
			if gotMeta.Options.DocumentFormat != format {
				t.Fatalf("reopened DocumentFormat = %q, want %q", gotMeta.Options.DocumentFormat, format)
			}
			if !documentConstraintsEqual(gotMeta.Options.DocumentConstraints, validDC) {
				t.Fatalf("reopened DocumentConstraints mismatch:\ngot:  %+v\nwant: %+v", gotMeta.Options.DocumentConstraints, validDC)
			}
			// Idempotent create after reopen also works.
			if _, err := mgr2.CreateCollection(meta); err != nil {
				t.Fatalf("post-reopen idempotent CreateCollection(%s): %v", colName, err)
			}
		})
	}
}

func TestDocumentConstraintsMetadataVersionGuard(t *testing.T) {
	dc := &DocumentConstraints{
		Columns: []DocumentColumnConstraint{
			{Name: "id", Type: RowColInt64, NotNull: true, PrimaryKey: true},
		},
		OrderedPrimaryKeyIDs: true,
	}

	// Unconstrained collections continue to encode as version 7.
	unconstrainedMeta := CollectionMeta{
		Name: "plain_doc",
		Options: CollectionOptions{
			Engine:         EngineDocument,
			DocumentFormat: DocumentFormatJSON,
		},
	}
	rawV7, err := encodeCollectionMeta(unconstrainedMeta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta(plain): %v", err)
	}
	unwrappedV7, err := decodeCollectionMetaEnvelope(rawV7)
	if err != nil {
		t.Fatalf("decodeCollectionMetaEnvelope(plain): %v", err)
	}
	var diskV7 collectionMetaDisk
	if err := json.Unmarshal(unwrappedV7, &diskV7); err != nil {
		t.Fatalf("json.Unmarshal(plain): %v", err)
	}
	if diskV7.Version != collectionMetaVersion {
		t.Fatalf("plain collection encoded version = %d, want %d", diskV7.Version, collectionMetaVersion)
	}

	// Constrained collections encode as version 8 so older binaries fail closed.
	constrainedMeta := CollectionMeta{
		Name: "constrained_doc",
		Options: CollectionOptions{
			Engine:              EngineDocument,
			DocumentFormat:      DocumentFormatJSON,
			DocumentConstraints: dc,
		},
	}
	rawV8, err := encodeCollectionMeta(constrainedMeta)
	if err != nil {
		t.Fatalf("encodeCollectionMeta(constrained): %v", err)
	}
	unwrappedV8, err := decodeCollectionMetaEnvelope(rawV8)
	if err != nil {
		t.Fatalf("decodeCollectionMetaEnvelope(constrained): %v", err)
	}
	var diskV8 collectionMetaDisk
	if err := json.Unmarshal(unwrappedV8, &diskV8); err != nil {
		t.Fatalf("json.Unmarshal(constrained): %v", err)
	}
	if diskV8.Version != collectionMetaVersionV8 {
		t.Fatalf("constrained collection encoded version = %d, want %d", diskV8.Version, collectionMetaVersionV8)
	}
	decoded, err := decodeCollectionMeta(rawV8)
	if err != nil {
		t.Fatalf("decodeCollectionMeta(v8): %v", err)
	}
	if !documentConstraintsEqual(decoded.Options.DocumentConstraints, dc) {
		t.Fatalf("decoded v8 DocumentConstraints mismatch: got %+v want %+v", decoded.Options.DocumentConstraints, dc)
	}

	// Version 7 bytes carrying document_constraints must be rejected.
	badV7JSON, err := json.Marshal(collectionMetaDisk{
		Version: collectionMetaVersion,
		Name:    constrainedMeta.Name,
		Options: constrainedMeta.Options,
	})
	if err != nil {
		t.Fatalf("json.Marshal(badV7): %v", err)
	}
	badV7Env, err := encodeCollectionMetaEnvelope(badV7JSON)
	if err != nil {
		t.Fatalf("encodeCollectionMetaEnvelope(badV7): %v", err)
	}
	if _, err := decodeCollectionMeta(badV7Env); err == nil {
		t.Fatal("decodeCollectionMeta accepted v7 record containing document_constraints, want error")
	}

	// Wire WAL payload rejects v8 without document_constraints and accepts v8 with them.
	wireV8, err := EncodeCatalogCreateCollectionCommandWALPayload(constrainedMeta)
	if err != nil {
		t.Fatalf("EncodeCatalogCreateCollectionCommandWALPayload(constrained): %v", err)
	}
	wireDecoded, err := DecodeCatalogCreateCollectionCommandWALPayload(wireV8, true)
	if err != nil {
		t.Fatalf("DecodeCatalogCreateCollectionCommandWALPayload(constrained): %v", err)
	}
	if !documentConstraintsEqual(wireDecoded.Options.DocumentConstraints, dc) {
		t.Fatalf("decoded wire v8 DocumentConstraints mismatch: got %+v want %+v", wireDecoded.Options.DocumentConstraints, dc)
	}
}
