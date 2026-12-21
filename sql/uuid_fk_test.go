package sql

import (
	"errors"
	"testing"

	"treedb.dev/collections"
)

func TestRejectAlterUUIDFKValueChangeSelfRef(t *testing.T) {
	selfFKs := []collections.RowForeignKeyConstraint{{
		Name:       "fk_self_parent",
		Columns:    []string{"parent_code"},
		RefTable:   "t_self_fk_uuid",
		RefColumns: []string{"code"},
	}}
	err := rejectAlterUUIDFKValueChange(nil, nil, "t_self_fk_uuid", selfFKs, map[string]bool{"code": true})
	if err == nil {
		t.Fatalf("expected self-FK referenced column UUID alter to fail with 0A000")
	}
	var sqlErr *SQLStateError
	if !errors.As(err, &sqlErr) || sqlErr.Code != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for self-FK referenced column, got %T: %v", err, err)
	}
	if err := rejectAlterUUIDFKValueChange(nil, nil, "t_self_fk_uuid", selfFKs, map[string]bool{"unrelated": true}); err != nil {
		t.Fatalf("unexpected error for unrelated column on self-FK table: %v", err)
	}
}
