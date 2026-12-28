package collections

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// DocumentColumnConstraint defines one SQL-constrained column on an
// EngineDocument collection.
type DocumentColumnConstraint struct {
	Name          string        `json:"name"`
	Type          RowColumnType `json:"type"`
	DeclaredType  string        `json:"declared_type,omitempty"`
	FoldName      bool          `json:"fold_name,omitempty"`
	NotNull       bool          `json:"not_null,omitempty"`
	PrimaryKey    bool          `json:"primary_key,omitempty"`
	AutoIncrement bool          `json:"auto_increment,omitempty"`
	DefaultExpr   string        `json:"default_expr,omitempty"`
}

// ToRowColumnDef converts c into a RowColumnDef with Nullable set to
// !c.NotNull so callers can reuse existing row helpers such as
// EncodeRowPrimaryKeyID and default-expression evaluation.
func (c DocumentColumnConstraint) ToRowColumnDef() RowColumnDef {
	return RowColumnDef{
		Name:          c.Name,
		Type:          c.Type,
		DeclaredType:  c.DeclaredType,
		FoldName:      c.FoldName,
		Nullable:      !c.NotNull,
		PrimaryKey:    c.PrimaryKey,
		AutoIncrement: c.AutoIncrement,
		DefaultExpr:   c.DefaultExpr,
	}
}

// DocumentConstraints declares optional SQL-enforced column constraints on an
// EngineDocument collection across template-v1, json, and bson document formats.
type DocumentConstraints struct {
	Columns []DocumentColumnConstraint `json:"columns"`
	// OrderedPrimaryKeyIDs records that every SQL-written document's primary
	// _id bytes are canonically encoded from the declared PrimaryKey column
	// via EncodeRowPrimaryKeyID.
	OrderedPrimaryKeyIDs bool `json:"ordered_primary_key_ids,omitempty"`
}

// ValidateDocumentConstraints validates dc fail-closed.
func ValidateDocumentConstraints(dc *DocumentConstraints) error {
	if dc == nil {
		return nil
	}
	if len(dc.Columns) == 0 {
		return errors.New("collections: document_constraints requires at least one column")
	}
	seen := make(map[string]struct{}, len(dc.Columns))
	pkCount := 0
	pkIdx := -1
	for i, col := range dc.Columns {
		if col.Name == "" {
			return fmt.Errorf("collections: document_constraints column[%d] name cannot be empty", i)
		}
		if !utf8.ValidString(col.Name) {
			return fmt.Errorf("collections: document_constraints column[%d] name must be valid UTF-8", i)
		}
		if strings.IndexByte(col.Name, '.') >= 0 {
			return fmt.Errorf("collections: document_constraints column %q cannot contain '.'", col.Name)
		}
		if strings.IndexByte(col.Name, 0) >= 0 {
			return fmt.Errorf("collections: document_constraints column %q cannot contain NUL byte", col.Name)
		}
		if err := validateTemplateV1FieldName(col.Name); err != nil {
			return fmt.Errorf("collections: document_constraints column %q: %w", col.Name, err)
		}
		if !utf8.ValidString(col.DeclaredType) {
			return fmt.Errorf("collections: document_constraints column %q declared_type must be valid UTF-8", col.Name)
		}
		if !utf8.ValidString(col.DefaultExpr) {
			return fmt.Errorf("collections: document_constraints column %q default_expr must be valid UTF-8", col.Name)
		}
		if _, dup := seen[col.Name]; dup {
			return fmt.Errorf("collections: document_constraints duplicate column name %q", col.Name)
		}
		seen[col.Name] = struct{}{}
		if !isValidRowColumnType(col.Type) {
			return fmt.Errorf("collections: document_constraints column %q has unsupported type %q", col.Name, col.Type)
		}
		if col.PrimaryKey {
			pkCount++
			pkIdx = i
			if pkCount > 1 {
				return fmt.Errorf("collections: document_constraints allows at most one primary_key column (second: %q)", col.Name)
			}
			if !col.NotNull {
				return fmt.Errorf("collections: document_constraints primary_key column %q cannot be nullable", col.Name)
			}
		}
		if col.AutoIncrement {
			if col.Type != RowColInt64 && col.Type != RowColUint64 {
				return fmt.Errorf("collections: document_constraints auto_increment column %q requires integer type (got %q)", col.Name, col.Type)
			}
			if !col.NotNull {
				return fmt.Errorf("collections: document_constraints auto_increment column %q cannot be nullable", col.Name)
			}
		}
		if col.DefaultExpr != "" {
			if strings.TrimSpace(col.DefaultExpr) == "" {
				return fmt.Errorf("collections: document_constraints column %q default expression cannot be empty", col.Name)
			}
			if col.AutoIncrement {
				return fmt.Errorf("collections: document_constraints column %q cannot be both auto_increment and have default_expr", col.Name)
			}
		}
	}
	if dc.OrderedPrimaryKeyIDs {
		if pkIdx < 0 {
			return errors.New("collections: document_constraints ordered_primary_key_ids requires a primary_key column")
		}
		pkCol := dc.Columns[pkIdx]
		if pkCol.Name == "_id" {
			return errors.New("collections: document_constraints ordered_primary_key_ids cannot be set when primary_key column is \"_id\"")
		}
		switch pkCol.Type {
		case RowColInt64, RowColUint64, RowColFloat64, RowColBool, RowColString, RowColBytes:
		default:
			return fmt.Errorf("collections: document_constraints ordered_primary_key_ids unsupported on primary_key column %q of type %s", pkCol.Name, pkCol.Type)
		}
	}
	return nil
}

func copyDocumentConstraints(dc *DocumentConstraints) *DocumentConstraints {
	if dc == nil {
		return nil
	}
	out := &DocumentConstraints{
		OrderedPrimaryKeyIDs: dc.OrderedPrimaryKeyIDs,
	}
	if len(dc.Columns) > 0 {
		out.Columns = make([]DocumentColumnConstraint, len(dc.Columns))
		copy(out.Columns, dc.Columns)
	}
	return out
}

func documentConstraintsEqual(a, b *DocumentConstraints) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.OrderedPrimaryKeyIDs != b.OrderedPrimaryKeyIDs {
		return false
	}
	if len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	return true
}
