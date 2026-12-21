package sql

import (
	"testing"

	"treedb.dev/collections"
)

func TestHasInsertTemporalDefault_OnConflictDoUpdate(t *testing.T) {
	schema := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "updated_at", Type: collections.RowColString, DeclaredType: "TIMESTAMPTZ", DefaultExpr: "NOW()"},
			{Name: "created_date", Type: collections.RowColString, DeclaredType: "DATE", DefaultExpr: "CURRENT_DATE"},
			{Name: "label", Type: collections.RowColString, DefaultExpr: "'fallback'"},
			{Name: "gen", Type: collections.RowColString, DefaultExpr: "NOW()", GeneratedExpr: "label"},
		},
	}

	cases := []struct {
		name string
		sql  string
		want bool
	}{
		{
			name: "on_conflict_do_update_temporal_default",
			sql:  "INSERT INTO items (id, updated_at, created_date, label) VALUES (1, '2026-01-01T00:00:00Z', '2026-01-01', 'a') ON CONFLICT (id) DO UPDATE SET updated_at = DEFAULT",
			want: true,
		},
		{
			name: "on_conflict_do_update_current_date_case_insensitive",
			sql:  "INSERT INTO items (id, updated_at, created_date, label) VALUES (1, '2026-01-01T00:00:00Z', '2026-01-01', 'a') ON CONFLICT (id) DO UPDATE SET CREATED_DATE = DEFAULT",
			want: true,
		},
		{
			name: "on_conflict_do_nothing_explicit_temporal_values",
			sql:  "INSERT INTO items (id, updated_at, created_date, label) VALUES (1, '2026-01-01T00:00:00Z', '2026-01-01', 'a') ON CONFLICT (id) DO NOTHING",
			want: false,
		},
		{
			name: "on_conflict_do_update_non_default_expr",
			sql:  "INSERT INTO items (id, updated_at, created_date, label) VALUES (1, '2026-01-01T00:00:00Z', '2026-01-01', 'a') ON CONFLICT (id) DO UPDATE SET updated_at = $1",
			want: false,
		},
		{
			name: "on_conflict_do_update_non_temporal_default",
			sql:  "INSERT INTO items (id, updated_at, created_date, label) VALUES (1, '2026-01-01T00:00:00Z', '2026-01-01', 'a') ON CONFLICT (id) DO UPDATE SET label = DEFAULT",
			want: false,
		},
		{
			name: "on_conflict_do_update_generated_col_excluded",
			sql:  "INSERT INTO items (id, updated_at, created_date, label) VALUES (1, '2026-01-01T00:00:00Z', '2026-01-01', 'a') ON CONFLICT (id) DO UPDATE SET gen = DEFAULT",
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.sql, err)
			}
			got := HasInsertTemporalDefault(stmt, schema)
			if got != tc.want {
				t.Fatalf("HasInsertTemporalDefault(%q) = %v, want %v", tc.sql, got, tc.want)
			}
		})
	}
}
